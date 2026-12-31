// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package enginegroup reconciles an LWS and its replica checkpoints.
package enginegroup

import (
	"context"
	"errors"
	"net"
	"sort"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/events"
	clientretry "k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type LWSDiscovery interface {
	Set(context.Context, client.ObjectKey) (r.LWSObservation, error)
	Replica(context.Context, *r.Replica) (*r.Topology, error)
}

type DisruptionPolicy interface {
	Retains(context.Context, *r.Replica, *r.Replica, r.DrainPolicy) error
}

type Operations interface {
	Route(context.Context, *r.Replica, *r.Topology, bool) (bool, error)
	Replace(context.Context, *r.Replica, *r.Topology) error
	Withdraw(context.Context, *r.Replica) (bool, error)
}

type Reconciler struct {
	Client     client.Client
	Reader     client.Reader
	Namespace  string
	Discovery  LWSDiscovery
	Disruption DisruptionPolicy
	Engines    map[string]r.Plugin
	Ops        Operations
	Recorder   events.EventRecorder
	Enabled    bool
	Timeout    time.Duration
	recent     sync.Map // namespaced LWS key to schedule
}

const backstop = 30 * time.Second

func (rec *Reconciler) config(ctx context.Context) (r.Config, error) {
	cm := &corev1.ConfigMap{}
	if err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: r.ConfigName}, cm); err != nil {
		return r.Config{}, err
	}
	cfg, err := r.Parse(cm)
	if err == nil && rec.Enabled && cfg.HealthTTL < 2*(rec.timeout()+cfg.ObservationInterval) {
		return r.Config{}, errors.New("healthTTL too short for observation and probe deadlines")
	}
	return cfg, err
}

// Temporary API or transport errors do not revoke an in-progress route.
// Shared failures back off the key. A single replica retries on its own delay.
func retryRead(err error) bool {
	var network net.Error
	var status apierrors.APIStatus
	return errors.As(err, &network) || apierrors.IsTooManyRequests(err) ||
		apierrors.IsTimeout(err) || errors.As(err, &status) && status.Status().Code >= 500
}

// Each pass works on private replica copies. Only the LWS reconciler writes
// status, so two replicas never compete for the same resource version.
type work struct {
	r.Replica
	active    bool
	unsettled bool
	serving   bool
	verified  time.Time
	ttl       time.Duration
	remove    bool
	delay     time.Duration
	finished  time.Time
	sample    observation
	id        string
	request   bool
	dispatch  *attempt
}

func (rec *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != rec.Namespace {
		return ctrl.Result{}, nil
	}
	// A failed pass can hide a healthy sample. Only an uninterrupted series
	// of successful reads and writes can confirm the same terminal instance.
	key := req.NamespacedName
	start := time.Now()
	prior, _ := rec.recent.LoadAndDelete(key)
	group, inv, err := rec.Bind(ctx, key)
	if err != nil {
		return ctrl.Result{}, err
	}
	if group == nil {
		return ctrl.Result{}, nil
	}
	jobs := replicas(group, inv)
	// The API list-map has no ordering. Keep status and its first blocked reason stable.
	sort.Slice(jobs, func(i, j int) bool {
		left, right := &jobs[i].State, &jobs[j].State
		if left.LeaderPodName != right.LeaderPodName {
			return left.LeaderPodName < right.LeaderPodName
		}
		return left.LeaderPodUID < right.LeaderPodUID
	})
	cfg, err := rec.config(ctx)
	if retryRead(err) && group.DeletionTimestamp == nil {
		return ctrl.Result{}, err
	}
	settings := &cfg
	if err != nil {
		settings = nil
	}
	queue, ok := prior.(*schedule)
	if !ok {
		queue = &schedule{}
	}
	batch := queue.selectJobs(group, inv, jobs, cfg, rec.Enabled, start)
	workqueue.ParallelizeUntil(ctx, batchSize, len(batch), func(i int) {
		job := batch[i]
		job.id = string(uuid.NewUUID())
		bounded, cancel := context.WithTimeout(ctx, rec.timeout())
		defer cancel()
		if err := rec.step(bounded, job, settings, inv); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "reconcile replica", "leader", job.State.LeaderPodName)
			job.fail(group, "ReconcileFailed")
		}
		job.finished = time.Now()
	})
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	rec.admit(ctx, group, jobs, settings)
	if inv != nil && settings != nil {
		rec.keepServing(ctx, jobs, settings, inv)
	}
	var sends []*work
	for _, job := range batch {
		if job.dispatch != nil {
			job.issue()
			sends = append(sends, job)
		}
	}
	if err := rec.commit(ctx, group, inv, jobs); err != nil {
		return ctrl.Result{}, err
	}
	if inv != nil && inv.Desired == 0 && len(jobs) == 0 && group.DeletionTimestamp == nil {
		return ctrl.Result{}, nil
	}
	if group.DeletionTimestamp != nil && len(group.Status.Replicas) == 0 && controllerutil.RemoveFinalizer(group, api.Finalizer) {
		return ctrl.Result{}, client.IgnoreNotFound(rec.Client.Update(ctx, group))
	}
	if len(sends) > 0 {
		workqueue.ParallelizeUntil(ctx, batchSize, len(sends), func(i int) {
			rec.send(ctx, sends[i])
		})
		for _, job := range sends {
			if run := job.dispatch; run != nil && run.peerLost {
				run.peer.unverified()
			}
		}
		// Retry only the result write, under the same version. Never
		// repeat a dispatch or detach commands from leader cancellation.
		if err := clientretry.OnError(clientretry.DefaultRetry, retryRead, func() error {
			return rec.commit(ctx, group, inv, jobs)
		}); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	delay := queue.update(ctx, group, jobs)
	if len(queue.checks) > 0 {
		rec.recent.Store(key, queue)
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func (rec *Reconciler) timeout() time.Duration {
	if rec.Timeout > 0 {
		return rec.Timeout
	}
	return 10 * time.Second
}
