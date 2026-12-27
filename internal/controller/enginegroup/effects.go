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
	if kind == r.Drain && group.State.Excluded != nil && !rec.Traffic.DrainStarted(group, &expected.Target) &&
		(live.Policy != expected.Policy || live.Policy.Unsettled || live.Policy.Invalid) {
		return errStale
	}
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
	group    *r.Replica
	cfg      *r.Config
	view     *r.Topology
	plan     *r.Transition
	sample   *observation
	peer     *work
	peerLost bool
	id       string
}

func (rec *Reconciler) refresh(ctx context.Context, run *attempt) (*r.Snapshot, error) {
	obs := rec.read(ctx, run.sample, run.group.UID, &run.view.Target, run.cfg.ProgressInterval)
	snapshot := obs.Snapshot
	if !eligible(run.group, run.view, snapshot) || !boundedSnapshot(snapshot, run.group.State.Size) {
		*run.sample = observation{}
		return nil, errStale
	}
	obs.Unstable = !run.view.Stable
	obs.Published = run.group.State.RouteID != "" && rec.Traffic.Published(run.group, &run.view.Target)
	run.sample.Observation = obs
	plan, err := r.Plan(&run.group.State, obs, run.cfg, time.Now(), run.id)
	if err != nil || plan.Action != run.plan.Action ||
		!slices.Equal(plan.Next.Pending.RetrySlots, run.plan.Next.Pending.RetrySlots) {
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
			if action.Kind == r.Resume && action.Issued {
				job.retract(cfg, "PromotionChanged")
				return nil
			}
			return retry(err)
		}
		done, err := rec.Ops.Route(bounded, group, view, false)
		if err != nil && action.Kind == r.Resume {
			job.retract(cfg, "PromotionChanged")
			return nil
		}
		if err != nil || !done {
			return retry(err)
		}
		if action.Kind == r.Resume && !rec.promote(bounded, job, run) {
			return nil
		}
	case r.Replace, r.Pause, r.ScaleDown, r.ScaleUp:
	default:
		return r.ErrCheckpoint
	}
	if next := action.EvictionRetryAt; action.Kind == r.Replace && next != nil && time.Now().Before(next.Time) {
		job.delay = min(cfg.ObservationInterval, time.Until(next.Time))
		return nil
	}
	start := time.Now()
	if reason := rec.prove(bounded, run); reason != "" {
		job.pinFailed = reason == "AwaitingRoutedDecode"
		if action.Kind == r.Resume {
			job.retract(cfg, reason)
			return nil
		}
		job.report(false, reason)
		return nil
	}
	switch action.Kind {
	case r.Resume:
		job.proof = proofFor(group, view.Target.Model, action.ID, start, cfg)
	case r.Replace:
		job.proof = proofFor(group, view.Target.Model, group.State.RouteID, start, cfg)
	}
	// Command issue shares a status write with siblings. Delay its final
	// read until after that write so a slow sibling cannot stale the proof.
	if plan.Action == r.Pause || plan.Action == r.ScaleUp || plan.Action == r.ScaleDown ||
		plan.Action == r.Launch || plan.Action == r.Bootstrap || plan.Action == r.Replace {
		job.dispatch = run
		return nil
	}
	// Probes may take seconds. Never use pre-probe engine state as authority.
	snapshot, err := rec.refresh(bounded, run)
	if err != nil {
		if action.Kind == r.Resume {
			job.retract(cfg, "PromotionChanged")
			return nil
		}
		return retry(err)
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

func (job *work) retract(cfg *r.Config, reason string) {
	job.hold(reason)
	job.delay = cfg.ProgressInterval
}

// Persist authorization after every private pin and before any gate opens.
// Each later pass revalidates the roster and patches at most one Pod.
func (rec *Reconciler) promote(ctx context.Context, job *work, run *attempt) bool {
	group, view := run.group, run.view
	action := group.State.Pending
	if !action.Issued {
		err := rec.Traffic.Candidate(ctx, group, &view.Target, action.ID)
		switch {
		case errors.Is(err, r.ErrGatePending):
			job.report(false, "WaitingForGates")
		case err != nil:
			job.retract(run.cfg, "AwaitingRoutedDecode")
		default:
			if _, err := rec.refresh(ctx, run); err != nil {
				job.retract(run.cfg, "PromotionChanged")
				return false
			}
			job.State = *run.plan.Next
			job.State.Pending.Issued = true
			job.report(false, "PromotionAuthorized")
		}
		return false
	}
	if err := rec.Traffic.Opened(ctx, group, &view.Target, action.ID); err != nil {
		if !errors.Is(err, r.ErrGatePending) || slices.ContainsFunc(view.Target.Endpoints, func(ep r.Endpoint) bool {
			return ep.Ports != ""
		}) {
			job.retract(run.cfg, "PromotionChanged")
			return false
		}
		job.report(false, "WaitingForGates")
		return false
	}
	if err := rec.fence(ctx, group, run.cfg, view); err != nil {
		job.retract(run.cfg, "PromotionChanged")
		return false
	}
	done, err := rec.Ops.Route(ctx, group, view, true)
	if err != nil {
		job.retract(run.cfg, "PromotionChanged")
		return false
	}
	return done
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
	snapshot, err := rec.refresh(ctx, run)
	if err != nil {
		return false
	}
	// A prior writer may have authorized a first close without reaching the gate.
	if run.plan.Action == r.Drain && run.group.State.Excluded != nil {
		joining := run.group.State.Pending.Joining[0]
		sample := &snapshot.Samples[joining.Slot]
		// A qualified successor permits settlement of an already authorized
		// drain. Finish will verify the reduced route without starting it.
		return sample.State == r.Standby && (sample.Member == joining || run.group.State.Pending.Issued)
	}
	return true
}

func minDeadline(action time.Time, timeout time.Duration) time.Time {
	if limit := time.Now().Add(timeout); limit.Before(action) {
		return limit
	}
	return action
}

// Refresh after persisting authorization and charging the attempt.
func (rec *Reconciler) send(ctx context.Context, job *work) {
	run, action := job.dispatch, job.State.Pending
	bounded, cancel := context.WithDeadline(ctx, minDeadline(action.Deadline.Time, rec.timeout()))
	defer cancel()
	if !rec.authorized(bounded, run) {
		// Only the issuer can retract a known-unsent command under
		// this resource version. A gate write may already be in flight.
		if action.Kind == r.Replace {
			job.unverified()
		}
		if action.Kind != r.Drain {
			action.Issued = run.group.State.Pending.Issued
			job.report(false, "DispatchDeferred")
		}
		return
	}
	if action.Kind == r.Drain {
		if !rec.permitClose(bounded, run) {
			if !run.group.State.Pending.Issued {
				job.State = run.group.State
				job.State.Pending, job.State.GrowthClaim = nil, ""
				job.State.IncidentDeadline, job.State.AttemptsRemaining = nil, 0
				job.summarize(job.sample.Snapshot, true)
			}
			job.report(true, "WaitingForServingPeer")
			return
		}
		if _, err := rec.Ops.Route(bounded, &job.Replica, run.view, false); err != nil {
			job.report(false, "DrainDeferred")
		}
		return
	}
	switch run.plan.Action {
	case r.Launch, r.Bootstrap:
		if err := rec.Engine.Launch(bounded, &run.view.Target, &job.State); err != nil {
			job.report(false, "LaunchUnconfirmed")
		}
		return
	case r.Replace:
		if err := rec.evict(bounded, job, run.view, run.cfg); err != nil {
			job.report(false, "ReplacementDeferred")
		}
		return
	}
	if err := rec.Engine.Dispatch(bounded, &run.view.Target, &job.State); err != nil {
		job.report(false, "CommandUnconfirmed")
	}
}
