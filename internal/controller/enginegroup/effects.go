// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"
	"slices"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

var errStale = errors.New("recovery inputs changed")

// A watch only wakes the controller. Check live policy, membership, the
// growth claim and the exact status version before every effect.
func (rec *Reconciler) fence(ctx context.Context, group *r.Replica, cfg *r.Config, expected *r.Topology) error {
	if !rec.Enabled || !expected.Target.Recover || group.State.Pending == nil ||
		!time.Now().Before(group.State.Pending.Deadline.Time) || group.DeletionTimestamp != nil {
		return errStale
	}
	current, err := rec.config(ctx)
	if err != nil {
		return err
	}
	if current != *cfg {
		return errStale
	}
	live, err := rec.Source.Inspect(ctx, group)
	if err != nil {
		return err
	}
	if !live.Stable || !live.Isolated || !live.Gated || !live.Target.Same(&expected.Target) ||
		!slices.Equal(live.Target.Endpoints, expected.Target.Endpoints) || live.Owner.UID != group.Spec.Set.UID {
		return errStale
	}
	kind := group.State.Pending.Kind
	if (kind == r.ScaleUp || kind == r.Drain && group.State.Excluded != nil) && group.State.GrowthClaim != api.GrowthAdmitted {
		return errStale
	}
	actual := &api.EngineGroup{}
	if err := rec.Reader.Get(ctx, client.ObjectKeyFromObject(group), actual); err != nil {
		return err
	}
	if actual.UID != group.UID || actual.ResourceVersion != group.ResourceVersion || actual.DeletionTimestamp != nil {
		return errStale
	}
	return ctx.Err()
}

type attempt struct {
	group  *r.Replica
	cfg    *r.Config
	view   *r.Topology
	plan   *r.Transition
	sample *observation
	id     string
}

func (rec *Reconciler) refresh(ctx context.Context, run *attempt) (*r.Snapshot, error) {
	started := time.Now()
	snapshot := rec.Engine.Observe(ctx, &run.view.Target)
	obs := r.Observation{
		Snapshot: snapshot, Started: started, Since: run.sample.since(snapshot, started),
		Unstable:  !run.view.Stable,
		Published: run.group.State.RouteID != "" && rec.Traffic.Published(run.group, &run.view.Target),
	}
	if !eligible(run.group, run.view, snapshot) {
		return nil, errStale
	}
	plan, err := r.Plan(&run.group.State, obs, run.cfg, time.Now(), run.id)
	if err != nil || plan.Action != run.plan.Action {
		return nil, errStale
	}
	return snapshot, rec.fence(ctx, run.group, run.cfg, run.view)
}

func (rec *Reconciler) execute(ctx context.Context, job *work, cfg *r.Config, view *r.Topology, plan *r.Transition) error {
	// Keep the pre-issue checkpoint for the last read after authorization.
	before := job.Replica
	group := &before
	action := group.State.Pending
	if action == nil || action.ID == "" {
		return r.ErrCheckpoint
	}
	bounded, cancel := context.WithDeadline(ctx, action.Deadline.Time)
	defer cancel()
	run := &attempt{group: group, cfg: cfg, view: view, plan: plan, sample: &job.sample, id: job.id}
	switch action.Kind {
	case r.Drain, r.Resume, r.Verify, r.Bootstrap:
		if action.Kind == r.Verify && group.State.DrainID != action.ID {
			break
		}
		// Defer the first planned close until all siblings have been read.
		// A restart can leave an issued drain with every gate still open.
		if action.Kind == r.Drain && group.State.Excluded != nil && !rec.Traffic.DrainStarted(group, &view.Target) {
			if !job.sample.Published {
				job.hold("RoutingChanged")
				return nil
			}
			job.dispatch = run
			return nil
		}
		if _, err := rec.refresh(bounded, run); err != nil {
			return retry(err)
		}
		done, err := rec.Ops.Route(bounded, group, view, false)
		if err != nil || !done {
			return retry(err)
		}
		if action.Kind == r.Resume {
			if err := rec.Traffic.Opened(bounded, group, &view.Target, action.ID); err != nil {
				job.report(false, "WaitingForGates")
				return nil
			}
			if err := rec.fence(bounded, group, cfg, view); err != nil {
				return retry(err)
			}
			done, err = rec.Ops.Route(bounded, group, view, true)
			if err != nil || !done {
				return retry(err)
			}
		}
	case r.Replace, r.Pause, r.ScaleDown, r.ScaleUp:
	default:
		return r.ErrCheckpoint
	}
	if reason := rec.prove(bounded, run); reason != "" {
		job.report(false, reason)
		return nil
	}
	// Command issue shares a status write with siblings. Delay its final
	// read until after that write so a slow sibling cannot stale the proof.
	if plan.Action == r.Pause || plan.Action == r.ScaleUp || plan.Action == r.ScaleDown {
		job.dispatch = run
		return nil
	}
	// Probes may take seconds. Never use pre-probe engine state as authority.
	snapshot, err := rec.refresh(bounded, run)
	if err != nil {
		return retry(err)
	}
	switch action.Kind {
	case r.Bootstrap:
		return retry(rec.Engine.Launch(bounded, &view.Target, &group.State))
	case r.Replace:
		return retry(client.IgnoreNotFound(rec.Ops.Replace(bounded, group, view)))
	case r.ScaleUp:
		if plan.Action != r.Launch {
			return r.ErrCheckpoint
		}
		if err := rec.Engine.Launch(bounded, &view.Target, &job.State); err != nil {
			job.report(false, "LaunchUnconfirmed")
		}
		return nil
	}
	// A successful proof supplies a new observation, including the actual
	// survivors to pause or a standby that vanished during the drain.
	if err := r.Finish(plan.Next, snapshot, cfg, job.id, time.Now()); err != nil {
		return err
	}
	job.State = *plan.Next
	job.summarize(snapshot, true)
	reason := "ServiceVerified"
	if job.State.Pending != nil {
		reason = job.State.Pending.Kind
	}
	job.report(false, reason)
	return nil
}

func retry(err error) error {
	if err == nil || errors.Is(err, errStale) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return err
}

func (rec *Reconciler) prove(ctx context.Context, run *attempt) string {
	group, target := run.group, &run.view.Target
	status := &group.State
	action := status.Pending
	id := status.DrainID
	switch action.Kind {
	case r.Resume, r.Replace:
		offer := action.ID
		if action.Kind == r.Replace {
			offer = status.RouteID
		}
		if err := rec.Traffic.Routed(ctx, group, target, offer); err != nil {
			return "AwaitingRoutedDecode"
		}
		return ""
	case r.Drain:
		id = action.ID
	}
	peers := status.Admitted
	if status.Excluded == nil && (action.Kind == r.Drain || action.Kind == r.Pause || action.Kind == r.ScaleDown) {
		peers = r.Survivors(status)
		if len(peers) == 0 {
			return "FaultChanged"
		}
	}
	idle := func() error {
		if action.Kind == r.Bootstrap {
			return nil
		}
		return rec.Engine.Idle(ctx, target, peers)
	}
	if err := rec.Traffic.Closed(ctx, group, target, id, idle); err != nil {
		return "AwaitingDrain"
	}
	if action.Kind == r.Verify {
		if err := rec.Engine.Verify(ctx, target, status.Admitted); err != nil {
			return "AwaitingDirectDecode"
		}
	}
	return ""
}

// A slow sibling or status write can outlive the original idle check.
func (rec *Reconciler) authorized(ctx context.Context, run *attempt) bool {
	if run.plan.Action != r.Drain && rec.prove(ctx, run) != "" {
		return false
	}
	_, err := rec.refresh(ctx, run)
	return err == nil
}

// A gate patch is conditional and repeatable. A command may only be
// dispatched by its original issuer, after confirming the status write.
func (rec *Reconciler) send(ctx context.Context, job *work) {
	run, action := job.dispatch, job.State.Pending
	bounded, cancel := context.WithDeadline(ctx, action.Deadline.Time)
	defer cancel()
	if !rec.authorized(bounded, run) {
		// Only the issuer can retract a known-unsent command under
		// this resource version. A gate write may already be in flight.
		if action.Kind != r.Drain {
			action.Issued = false
			job.report(false, "DispatchDeferred")
		}
		return
	}
	if action.Kind == r.Drain {
		if _, err := rec.Ops.Route(bounded, &job.Replica, run.view, false); err != nil {
			job.report(false, "DrainDeferred")
		}
		return
	}
	if err := rec.Engine.Dispatch(bounded, &run.view.Target, &job.State); err != nil {
		job.report(false, "CommandUnconfirmed")
	}
}
