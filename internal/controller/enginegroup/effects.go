// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

var errStale = errors.New("recovery inputs changed")

type attempt struct {
	cfg      *r.Config
	view     *r.Topology
	plan     *r.Decision
	before   *api.ReplicaStatus
	peer     *work
	peerLost bool
}

func (rec *Reconciler) current(ctx context.Context, group *r.Replica, expected *r.Topology) bool {
	live, err := rec.Discovery.Replica(ctx, group)
	return err == nil && eligible(group, live) && live.Stable == expected.Stable && live.Policy == expected.Policy &&
		live.Target.Same(&expected.Target) &&
		slices.Equal(live.Target.Endpoints, expected.Target.Endpoints)
}

// A watch only wakes the controller. Re-read all authority after the write-ahead record.
func (rec *Reconciler) fence(ctx context.Context, job *work) bool {
	run := job.dispatch
	cfg, err := rec.config(ctx)
	if err != nil || cfg != *run.cfg || !rec.Enabled || !rec.current(ctx, &job.Replica, run.view) {
		return false
	}
	live := &api.LWSRecovery{}
	if err := rec.Reader.Get(ctx, client.ObjectKeyFromObject(&job.Replica), live); err != nil ||
		live.UID != job.UID || live.ResourceVersion != job.ResourceVersion || live.DeletionTimestamp != nil {
		return false
	}
	return ctx.Err() == nil && time.Now().Before(job.State.Pending.Deadline.Time) &&
		slices.ContainsFunc(live.Status.Replicas, func(st api.ReplicaStatus) bool {
			return st.LeaderPodUID == job.State.LeaderPodUID && st.Pending != nil && st.Pending.ID == job.State.Pending.ID &&
				st.Pending.Issued && st.Pending.Kind == job.State.Pending.Kind && st.Pending.Payload == job.State.Pending.Payload
		})
}

func (rec *Reconciler) refresh(ctx context.Context, job *work) *r.Input {
	run := job.dispatch
	target := &run.view.Target
	if !rec.current(ctx, &job.Replica, run.view) {
		return nil
	}
	obs := rec.read(ctx, &job.sample, job.UID, target, run.cfg.ProgressInterval)
	if !complete(target, obs.Snapshot, run.before) {
		return nil
	}
	in := r.Input{
		Target: target, Snapshot: obs.Snapshot, State: run.before.DeepCopy(),
		Confirmed: obs.Started.Sub(obs.Since) >= run.cfg.ConfirmWindow,
	}
	plan := enginePlan(rec.Engines[target.Engine], in)
	if !reflect.DeepEqual(&plan, run.plan) {
		return nil
	}
	if plan.Kind == r.Ready {
		if !rec.verify(ctx, &in, &plan) {
			return nil
		}
	} else if !safeAction(&in, &plan) {
		return nil
	}
	if plan.Kind == r.Replace || plan.Disruptive {
		current := r.Decision{Admitted: in.State.Admitted, Excluded: in.State.Excluded}
		if !r.Published(target, current.Admitted) || !rec.verify(ctx, &in, &current) {
			return nil
		}
	}
	if !rec.fence(ctx, job) {
		return nil
	}
	in.State = job.State.DeepCopy()
	return &in
}

func (rec *Reconciler) send(ctx context.Context, job *work) {
	run, action := job.dispatch, job.State.Pending
	deadline := time.Now().Add(rec.timeout())
	if deadline.After(action.Deadline.Time) {
		deadline = action.Deadline.Time
	}
	bounded, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if action.Disruptive && !rec.permit(bounded, job) {
		job.unsent("DisruptionDeferred")
		return
	}
	in := rec.refresh(bounded, job)
	if in == nil {
		job.unsent("DispatchDeferred")
		return
	}
	switch action.Kind {
	case r.Publish:
		if _, err := rec.Ops.Route(bounded, &job.Replica, run.view, true); err != nil {
			job.report(true, "PublicationDeferred")
		}
	case r.Replace:
		if err := rec.evict(bounded, job, run.view, run.cfg); err != nil {
			job.report(true, "ReplacementUnconfirmed")
		}
	case r.Command:
		executor, ok := rec.Engines[in.Target.Engine].(r.ActionExecutor)
		if !ok {
			job.unsent("CommandUnsupported")
			return
		}
		if err := executor.Dispatch(bounded, *in); err != nil {
			job.report(true, "CommandUnconfirmed")
		}
	}
}

// Only this issuer can release a known-unsent intent. A failed result write
// leaves an ambiguous issued command which a successor must never resend.
func (job *work) unsent(reason string) {
	if job.State.Pending.Kind != r.Publish {
		job.State.Pending = job.dispatch.before.Pending.DeepCopy()
		job.State.DiagnosisDeadline = job.dispatch.before.DiagnosisDeadline.DeepCopy()
		if job.dispatch.plan.Disruptive {
			job.restoreBudget()
			job.State.GrowthClaim = ""
		}
	}
	job.unverified()
	job.report(true, reason)
}

// A planned interruption refused by the live policy did not start an incident.
func (job *work) restoreBudget() {
	before := job.dispatch.before
	job.State.IncidentDeadline = before.IncidentDeadline.DeepCopy()
	job.State.AttemptsRemaining = before.AttemptsRemaining
}
