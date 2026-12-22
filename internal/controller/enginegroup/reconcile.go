// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package enginegroup reconciles an LWS and its replica checkpoints.
package enginegroup

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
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
	recent    sync.Map // namespaced LWS key to terminal samples by leader UID
}

const backstop = 30 * time.Second

func (rec *Reconciler) config(ctx context.Context) (r.Config, error) {
	cm := &corev1.ConfigMap{}
	if err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: r.ConfigName}, cm); err != nil {
		return r.Config{}, err
	}
	return r.Parse(cm)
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
	active   bool
	remove   bool
	delay    time.Duration
	sample   observation
	request  *r.Decision
	dispatch *r.Topology
}

func (rec *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != rec.Namespace {
		return ctrl.Result{}, nil
	}
	group, inv, err := rec.Source.Load(ctx, req.NamespacedName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if group == nil {
		rec.recent.Delete(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	key := req.NamespacedName
	prior, _ := rec.recent.Load(key)
	cached, hasPrior := prior.(map[types.UID]observation)
	jobs := replicas(group, inv)
	cfg, err := rec.config(ctx)
	if retryRead(err) && group.DeletionTimestamp == nil {
		return ctrl.Result{}, err
	}
	settings := &cfg
	if err != nil {
		settings = nil
	}
	workqueue.ParallelizeUntil(ctx, 8, len(jobs), func(i int) {
		job := &jobs[i]
		if hasPrior {
			job.sample = cached[job.State.LeaderPodUID]
		}
		bounded, cancel := context.WithTimeout(ctx, rec.timeout())
		defer cancel()
		if err := rec.step(bounded, job, settings, inv); err != nil {
			ctrl.LoggerFrom(ctx).Error(err, "reconcile replica", "leader", job.State.LeaderPodName)
			job.fail(group, "ReconcileFailed")
		}
	})
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	rec.admit(ctx, group, jobs, settings)
	if inv != nil && inv.Desired > 1 {
		keepServing(jobs, settings)
	}
	next := make(map[types.UID]observation)
	delay := backstop
	var sends []*work
	for i := range jobs {
		job := &jobs[i]
		if job.remove {
			delay = min(delay, time.Second)
			continue
		}
		if job.active && job.sample.terminal() {
			next[job.State.LeaderPodUID] = job.sample
		}
		if job.dispatch != nil {
			if job.State.Pending.Kind == r.Drain {
				job.State.Pending.Issued = true
				summarize(&job.Replica, job.sample.Snapshot, true)
			}
			sends = append(sends, job)
		}
		delay = min(delay, job.delay)
	}
	if err := rec.commit(ctx, group, inv, jobs); err != nil {
		return ctrl.Result{}, err
	}
	if len(next) > 0 {
		rec.recent.Store(key, next)
	} else {
		rec.recent.Delete(key)
	}
	if inv != nil && inv.Desired == 0 && len(jobs) == 0 {
		return ctrl.Result{}, nil
	}
	if group.DeletionTimestamp != nil && len(group.Status.Replicas) == 0 && controllerutil.RemoveFinalizer(group, api.Finalizer) {
		return ctrl.Result{}, client.IgnoreNotFound(rec.Client.Update(ctx, group))
	}
	if len(sends) > 0 {
		// Authorize a first close and send it in the same pass. Later retries
		// must still find a serving peer while all gates remain published.
		workqueue.ParallelizeUntil(ctx, 8, len(sends), func(i int) {
			rec.send(ctx, sends[i], settings)
		})
		// Retry only the result write, under the same version. Never
		// repeat a dispatch or detach commands from leader cancellation.
		if err := clientretry.OnError(clientretry.DefaultRetry, retryRead, func() error {
			return rec.commit(ctx, group, inv, jobs)
		}); err != nil {
			return ctrl.Result{}, err
		}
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
	enabled := rec.Enabled && view.Mode == api.Recover
	obs.Published = enabled && st.RouteID != "" && rec.Traffic.Published(&job.Replica, &view.Target)
	job.sample.Observation = obs
	summarize(&job.Replica, obs.Snapshot, enabled)
	if !enabled {
		if st.Pending != nil || st.GrowthClaim != "" {
			job.hold("RecoveryPaused")
			return nil
		}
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
	return rec.decide(ctx, job, cfg, view, obs)
}

func eligible(group *r.Replica, view *r.Topology, snap *r.Snapshot) bool {
	return view.Gated && view.Isolated && view.Target.Recover && view.Target.Model != "" &&
		len(view.Target.Endpoints) == int(group.State.Size) && snap != nil &&
		len(snap.Samples) == int(group.State.Size) && group.State.Size > 1
}

func (job *work) hold(reason string) {
	job.sample = observation{}
	if job.State.Pending == nil {
		r.CancelClaim(&job.State)
	} else if job.State.Pending.Kind == r.Resume {
		r.Retract(&job.State, string(uuid.NewUUID()), time.Now())
	}
	clearObservation(&job.Replica, reason)
	job.delay = 5 * time.Second
	job.report(true, reason)
}

func (rec *Reconciler) decide(ctx context.Context, job *work, cfg *r.Config, view *r.Topology, obs r.Observation) error {
	status := &job.State
	now := time.Now()
	decision := r.Decide(status, obs, cfg, now)
	if decision.Step != r.Withdraw && servingRoute(status) && !obs.Published {
		job.hold("RoutingChanged")
		return nil
	}
	// A scaling or rolling LWS can still have healthy, published replicas.
	// Keep observing them and allow a compensating close, but do not
	// advance recovery while the workload controllers are catching up.
	if !view.Stable && decision.Step != r.Ready && decision.Step != r.Withdraw && decision.Step != r.Hold {
		decision = r.Decision{Step: r.Wait, Reason: "WaitingForWorkload"}
	}
	job.delay = cfg.ProgressInterval
	blocked, reason := false, decision.Step
	switch decision.Step {
	case r.Execute, r.Launch:
		return rec.execute(ctx, job, cfg, view, decision.Step)
	case r.Hold:
		if status.Pending != nil && status.Pending.Kind == r.Resume {
			job.hold(decision.Reason)
			return nil
		}
		blocked, reason, job.delay = true, decision.Reason, cfg.ObservationInterval
	case r.Ready:
		reason, job.delay = decision.Reason, cfg.ObservationInterval
	case r.Wait:
		reason = decision.Reason
	case r.StopRepair:
		blocked, reason = true, decision.Reason
	case r.Reserve, r.Drain:
		if status.Excluded != nil {
			job.request = &decision
			return nil
		}
	}
	if err := r.Stage(status, obs, &decision, cfg, string(uuid.NewUUID()), now); err != nil {
		return err
	}
	if status.Pending != nil && decision.Step != r.Hold && decision.Step != r.Wait {
		reason = status.Pending.Kind
	}
	summarize(&job.Replica, obs.Snapshot, true)
	job.report(blocked, reason)
	return nil
}
