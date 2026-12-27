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

type Source interface {
	Retains(context.Context, *r.Replica, *r.Replica, r.DrainPolicy) error
	Load(context.Context, client.ObjectKey) (*api.EngineGroup, *r.Inventory, error)
	Inspect(context.Context, *r.Replica) (*r.Topology, error)
}

type Operations interface {
	Route(context.Context, *r.Replica, *r.Topology, bool) (bool, error)
	Replace(context.Context, *r.Replica, *r.Topology) error
	Withdraw(context.Context, *r.Replica) (bool, error)
}

type Traffic interface {
	Published(*r.Replica, *r.Target) bool
	DrainStarted(*r.Replica, *r.Target) bool
	Closed(context.Context, *r.Replica, *r.Target, string, func() error) error
	Candidate(context.Context, *r.Replica, *r.Target, string) error
	Opened(context.Context, *r.Replica, *r.Target, string) error
	Routed(context.Context, *r.Replica, *r.Target, string) error
}

type Reconciler struct {
	Client    client.Client
	Reader    client.Reader
	Namespace string
	Source    Source
	Engine    r.Driver
	Ops       Operations
	Traffic   Traffic
	Recorder  events.EventRecorder
	Enabled   bool
	Timeout   time.Duration
	recent    sync.Map // namespaced LWS key to schedule
}

const backstop = 30 * time.Second

func (rec *Reconciler) config(ctx context.Context) (r.Config, error) {
	cm := &corev1.ConfigMap{}
	if err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: r.ConfigName}, cm); err != nil {
		return r.Config{}, err
	}
	cfg, err := r.Parse(cm)
	if err == nil && rec.Enabled && cfg.RouteProofTTL < 2*(rec.timeout()+cfg.ObservationInterval) {
		return r.Config{}, errors.New("routeProofTTL too short for observation and probe deadlines")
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
	serving   bool
	proof     *routeProof
	pinFailed bool
	remove    bool
	delay     time.Duration
	finished  time.Time
	sample    observation
	id        string
	request   *r.Transition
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
	group, inv, err := rec.Source.Load(ctx, key)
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
			job.apply(job.dispatch.plan)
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
		// Authorize a first close and send it in the same pass. Later retries
		// must still find a serving peer while all gates remain published.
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
	return backstop
}

func (rec *Reconciler) step(ctx context.Context, job *work, cfg *r.Config, inv *r.Inventory) error {
	st := &job.State
	if !job.active {
		return rec.retire(ctx, job, cfg, inv)
	}
	if st.Pending != nil && st.Pending.Kind == r.Withdraw {
		return rec.withdraw(ctx, job, cfg)
	}
	if cfg == nil {
		job.hold("InvalidConfiguration")
		return nil
	}
	view, err := rec.Source.Inspect(ctx, &job.Replica)
	if err != nil {
		if retryRead(err) {
			return err
		}
		job.hold("TopologyUnavailable")
		return nil
	}
	job.delay = cfg.ObservationInterval
	if st.Pending != nil || len(st.Faulted) > 0 || st.GrowthClaim != "" {
		job.delay = cfg.ProgressInterval
	}
	obs := rec.observe(ctx, job, view)
	if obs.Snapshot == nil {
		job.hold("AwaitingObservation")
		return nil
	}
	if !boundedSnapshot(obs.Snapshot, st.Size) {
		job.hold("CheckpointIdentityTooLarge")
		return nil
	}
	enabled := rec.Enabled && view.Mode == api.Recover
	obs.Unstable = !view.Stable
	obs.Published = enabled && st.RouteID != "" && rec.Traffic.Published(&job.Replica, &view.Target)
	job.sample.Observation = obs
	defer rec.checkRoute(ctx, job, cfg, view)
	if !enabled {
		if st.Pending != nil || st.GrowthClaim != "" {
			job.hold("RecoveryPaused")
			return nil
		}
		job.summarize(obs.Snapshot, false)
		reason := "ObserveOnly"
		if view.Mode == api.Recover {
			reason = "RecoveryDisabled"
		}
		job.report(false, reason)
		return nil
	}
	if !eligible(&job.Replica, view, obs.Snapshot) {
		job.hold("RecoveryUnsupported")
		return nil
	}
	plan, err := r.Plan(st, obs, cfg, time.Now(), job.id)
	if err != nil {
		return err
	}
	if plan.Reason == "ConfirmingTerminalMember" && job.sample.first.After(obs.Started) {
		plan.RequeueAfter = min(cfg.ProgressInterval, cfg.ConfirmWindow)
		if action := st.Pending; action != nil && action.Deadline.After(time.Now()) {
			plan.RequeueAfter = min(plan.RequeueAfter, time.Until(action.Deadline.Time))
		}
	}
	if !plan.NeedsAdmission && plan.Action == "" {
		job.apply(&plan)
		return nil
	}
	job.delay = plan.RequeueAfter
	job.summarize(obs.Snapshot, true)
	if plan.NeedsAdmission {
		job.request = &plan
		return nil
	}
	return rec.execute(ctx, job, cfg, view, &plan)
}

func eligible(group *r.Replica, view *r.Topology, snap *r.Snapshot) bool {
	return view.Gated && view.Isolated && view.Target.Recover && view.Target.Model != "" &&
		len(view.Target.Endpoints) == int(group.State.Size) && snap != nil &&
		len(snap.Samples) == int(group.State.Size) && group.State.Size > 1
}

func (job *work) hold(reason string) {
	plan := r.Suspend(&job.State, reason, job.id, time.Now())
	job.apply(&plan)
}

func (job *work) apply(plan *r.Transition) {
	job.State, job.delay = *plan.Next, plan.RequeueAfter
	if plan.ClearObservation {
		job.sample = observation{}
		job.clearObservation(plan.Reason)
	} else {
		job.summarize(job.sample.Snapshot, true)
		if !job.serving {
			job.State.RouteProof = nil
		}
	}
	job.report(plan.Blocked, plan.Reason)
}
