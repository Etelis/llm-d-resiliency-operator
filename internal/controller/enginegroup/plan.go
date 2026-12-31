// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const (
	payloadLimit = 8192
	attemptLimit = 8
)

func (job *work) hold(reason string) {
	job.clearObservation(reason)
	job.report(true, reason)
	job.delay = 5 * time.Second
	job.sample = observation{}
}

func (rec *Reconciler) step(ctx context.Context, job *work, cfg *r.Config, inv *r.Inventory) error {
	if !job.active {
		return rec.retire(ctx, job, inv)
	}
	if cfg == nil {
		job.hold("InvalidConfiguration")
		return nil
	}
	view, err := rec.Discovery.Replica(ctx, &job.Replica)
	if err != nil {
		if retryRead(err) {
			return err
		}
		job.hold("TopologyUnavailable")
		return nil
	}
	st, target := &job.State, &view.Target
	plugin := rec.Engines[target.Engine]
	if plugin == nil || target.Engine == "" {
		job.hold("UnknownEngine")
		return nil
	}
	if !compatible(st, target) {
		job.hold("InvalidCheckpoint")
		return nil
	}
	enabled := rec.Enabled && view.Mode == api.Recover && inv != nil && inv.Mode == api.Recover
	if enabled && !eligible(&job.Replica, view) {
		job.hold("RecoveryUnsupported")
		return nil
	}
	if enabled && r.InheritedOffer(st, target) != nil {
		// Compensate for an already published port before consulting the engine.
		// A blocked plan or an ambiguous command must not strand an offer.
		job.hold("ProcessRestarted")
		live, err := rec.config(ctx)
		if err != nil || live != *cfg || !rec.current(ctx, &job.Replica, view) {
			return err
		}
		_, err = rec.Ops.Route(ctx, &job.Replica, view, false)
		return err
	}
	if !enabled {
		target.Recover = false
	}
	job.delay = cfg.ObservationInterval
	job.verified = time.Time{}
	obs := rec.read(ctx, &job.sample, job.UID, target, job.delay)
	if !complete(target, obs.Snapshot, st) {
		job.hold("AwaitingObservation")
		return nil
	}
	if !enabled {
		job.summarize(obs.Snapshot, false)
		job.report(st.Pending != nil, "ObserveOnly")
		return nil
	}
	st.Engine, st.Version, st.Model = target.Engine, r.Version, target.Model
	job.delay = cfg.ProgressInterval
	in := r.Input{
		Target: target, Snapshot: obs.Snapshot, State: st.DeepCopy(),
		Confirmed: obs.Started.Sub(obs.Since) >= cfg.ConfirmWindow,
	}
	plan := enginePlan(plugin, in)
	job.unsettled = !view.Stable || view.Policy.Unsettled || inv.Policy.Unsettled
	// A standalone rollout can require the new revision to serve before
	// the next replica starts. Discovery separately verifies that revision.
	bootstrap := view.Stable && plan.Kind == r.Ready && plan.Excluded == nil &&
		(len(st.Admitted) == 0 || st.Pending != nil && st.Pending.Kind == r.Publish && sameRoster(st, &plan))
	if !job.unsettled || bootstrap {
		rec.decide(ctx, job, cfg, view, &in, &plan)
	} else {
		rec.observeUnsettled(ctx, job, view, &in, &plan)
	}
	if job.confirming() && !in.Confirmed {
		job.delay = min(job.delay, max(time.Millisecond, time.Until(job.sample.first.Add(cfg.ConfirmWindow))))
	}
	job.summarize(obs.Snapshot, true)
	if job.unsettled {
		condition(&job.Replica, "FullCapacity", metav1.ConditionFalse, "WaitingForWorkload")
	}
	return nil
}

// Scaling and rollouts hold every action. They do not hide published members
// that the engine still verifies.
func (rec *Reconciler) observeUnsettled(ctx context.Context, job *work, view *r.Topology, in *r.Input, plan *r.Decision) {
	st := &job.State
	if st.Pending == nil && plan.Kind == r.Ready && len(st.Admitted) > 0 && sameRoster(st, plan) &&
		r.Published(in.Target, st.Admitted) && rec.verify(ctx, in, plan) && rec.current(ctx, &job.Replica, view) {
		job.serving, job.verified = true, job.sample.Started
	}
	job.report(true, "WaitingForWorkload")
}

func enginePlan(plugin r.Plugin, in r.Input) r.Decision {
	plan := plugin.Plan(in)
	if plan.Kind == r.Command {
		if _, ok := plugin.(r.ActionExecutor); !ok {
			return r.Decision{Kind: r.Block, Reason: "CommandUnsupported"}
		}
	}
	return plan
}

func compatible(st *api.ReplicaStatus, target *r.Target) bool {
	if st.Version == 0 {
		return st.Engine == "" && st.Model == "" && !r.Checkpointed(st)
	}
	if st.Version != r.Version || st.Engine != target.Engine || st.Model != target.Model ||
		!payload(st.EngineState) || !boundedBinding(&st.ReplicaBinding) || !validCheckpointMembers(st) ||
		st.AttemptsRemaining < 0 || st.AttemptsRemaining > attemptLimit ||
		st.IncidentDeadline == nil && st.AttemptsRemaining != 0 {
		return false
	}
	if a := st.Pending; a != nil {
		if a.ID == "" || !a.Issued || st.IncidentDeadline == nil || a.Deadline.After(st.IncidentDeadline.Time) ||
			a.Removing < 0 || a.Removing >= st.Size || len(a.Joining) > 1 || a.StartedAt.IsZero() ||
			a.Disruptive && st.GrowthClaim != api.GrowthAdmitted ||
			!a.Deadline.After(a.StartedAt.Time) {
			return false
		}
		return a.Kind == r.Publish || a.Kind == r.Replace || a.Kind == r.Command && a.Payload != "" && payload(a.Payload)
	}
	return true
}

func validCheckpointMembers(st *api.ReplicaStatus) bool {
	if len(st.Admitted) == 0 {
		return st.Excluded == nil && st.Pending == nil && st.GrowthClaim == ""
	}
	n := len(st.Admitted)
	if st.Excluded != nil {
		if st.Excluded.Slot <= 0 || st.Excluded.Slot >= st.Size || st.Excluded.Pod.UID == "" {
			return false
		}
		n++
	}
	if n != int(st.Size) || st.Admitted[0].Pod.Name != st.LeaderPodName || st.Admitted[0].Pod.UID != st.LeaderPodUID {
		return false
	}
	previous := int32(-1)
	for _, m := range st.Admitted {
		if m.Slot <= previous || m.Slot >= st.Size || m.Pod.UID == "" || m.Pod.Name == "" || m.ContainerID == "" ||
			st.Excluded != nil && st.Excluded.Slot == m.Slot || m.Port < 0 || m.Port > 65535 {
			return false
		}
		previous = m.Slot
	}
	return true
}

func payload(value string) bool {
	return value == "" || bounded(value, payloadLimit) && json.Valid([]byte(value))
}

func (rec *Reconciler) decide(ctx context.Context, job *work, cfg *r.Config, view *r.Topology, in *r.Input, plan *r.Decision) {
	st := &job.State
	action := st.Pending
	if !payload(plan.State) {
		job.report(true, "InvalidEngineState")
		return
	}
	if action != nil && action.Kind == r.Publish && publicationFault(in, plan) {
		st.Pending = nil
		job.report(false, "PublicationInterrupted")
		return
	}
	if action != nil && !time.Now().Before(action.Deadline.Time) &&
		(action.Kind == r.Command || plan.Kind != r.Ready || !publishedResult(in, plan)) {
		job.report(true, "ActionExpired")
		return
	}
	if st.GrowthClaim == api.GrowthPending && !plan.Disruptive {
		st.GrowthClaim = ""
	}
	switch plan.Kind {
	case r.Diagnose:
		rec.diagnose(ctx, job, cfg, view, plan.Reason)
	case r.Ready:
		if action != nil && action.Kind == r.Publish && !sameRoster(st, plan) || !rec.verify(ctx, in, plan) {
			job.report(true, "ServiceUnverified")
			return
		}
		// Recheck identity after verification, which may have outlived a Pod.
		if !rec.current(ctx, &job.Replica, view) {
			job.report(true, "TopologyChanged")
			return
		}
		st.DiagnosisDeadline = nil
		st.EngineState, st.Admitted, st.Excluded = plan.State, slices.Clone(plan.Admitted), plan.Excluded.DeepCopy()
		if r.Published(in.Target, st.Admitted) {
			st.Pending, st.GrowthClaim, st.IncidentDeadline, st.AttemptsRemaining = nil, "", nil, 0
			job.delay = cfg.ObservationInterval
			job.serving, job.verified = true, job.sample.Started
			job.report(false, "ServiceVerified")
			return
		}
		if action != nil && action.Kind != r.Publish {
			st.Pending = nil
		}
		job.stage(cfg, view, in, plan, r.Publish)
	case r.Commit:
		if action != nil && action.Kind != r.Command || plan.State == "" || plan.State == st.EngineState && action == nil {
			job.report(true, "InvalidProgress")
			return
		}
		st.EngineState, st.Pending = plan.State, nil
		job.report(false, "ProgressRecorded")
	case r.Command, r.Replace:
		if !safeAction(in, plan) {
			job.report(true, "ActionRejected")
			return
		}
		if plan.Disruptive || plan.Kind == r.Replace {
			current := r.Decision{Admitted: st.Admitted, Excluded: st.Excluded}
			if !r.Published(in.Target, st.Admitted) || !rec.verify(ctx, in, &current) {
				job.report(true, "ServiceUnverified")
				return
			}
			job.serving, job.verified = true, job.sample.Started
		}
		if plan.Disruptive && st.GrowthClaim != api.GrowthAdmitted {
			job.request = true
			return
		}
		job.stage(cfg, view, in, plan, plan.Kind)
		if job.dispatch != nil {
			st.DiagnosisDeadline = nil
		}
	case r.Wait, r.Block:
		if plan.Reason == "" {
			plan.Reason = plan.Kind
		}
		job.report(plan.Kind == r.Block, plan.Reason)
	default:
		job.report(true, "InvalidPlan")
	}
}

// After a metadata or eviction timeout, only recognize an already converged
// result. Never authorize a late write or infer an engine command outcome.
func publishedResult(in *r.Input, plan *r.Decision) bool {
	return (in.State.Pending.Kind == r.Publish || in.State.Pending.Kind == r.Replace) &&
		r.Published(in.Target, plan.Admitted)
}

func confirmedLoss(in *r.Input, slot int32) bool {
	if !in.Confirmed || slot <= 0 || slot >= in.State.Size {
		return false
	}
	sample := &in.Snapshot.Samples[slot]
	return sample.State == r.Terminal && slices.ContainsFunc(in.State.Admitted, func(m api.Member) bool {
		return r.SameMember(&m, &sample.Member)
	})
}

// Interrupt only metadata convergence. Re-observe before authorizing any
// native command, preserving the incident budget and partial publication.
func publicationFault(in *r.Input, plan *r.Decision) bool {
	if !in.Confirmed {
		return false
	}
	for i := range in.State.Admitted {
		m := &in.State.Admitted[i]
		if confirmedLoss(in, m.Slot) {
			return true
		}
		if plan.Kind == r.Ready && plan.Excluded != nil && *plan.Excluded == *m && m.Slot > 0 && m.Slot < in.State.Size &&
			restarted(m, &in.Target.Endpoints[m.Slot].Member) {
			return true
		}
	}
	return false
}

func safeAction(in *r.Input, plan *r.Decision) bool {
	st := in.State
	if len(st.Admitted) == 0 {
		return false
	}
	if plan.Kind == r.Replace {
		lost := st.Excluded
		return lost != nil && lost.Slot > 0 && lost.Slot < st.Size &&
			r.SameMember(&in.Target.Endpoints[lost.Slot].Member, lost) &&
			(st.Pending == nil || st.Pending.Kind == r.Replace && st.Pending.EvictionRetryAt != nil &&
				!time.Now().Before(st.Pending.EvictionRetryAt.Time))
	}
	if st.Pending != nil || plan.Payload == "" || !payload(plan.Payload) ||
		plan.Removing != 0 && !confirmedLoss(in, plan.Removing) {
		return false
	}
	for _, member := range st.Admitted {
		if member.Slot < 0 || member.Slot >= st.Size || !r.SameMember(&member, &in.Target.Endpoints[member.Slot].Member) {
			return false
		}
	}
	if len(plan.Joining) > 0 {
		if len(plan.Joining) != 1 || st.Excluded == nil || !plan.Disruptive {
			return false
		}
		join := plan.Joining[0]
		return join.Slot > 0 && join.Slot < st.Size && join.Slot == st.Excluded.Slot && join.Pod.UID != "" &&
			r.SameMember(&join, &in.Target.Endpoints[join.Slot].Member)
	}
	return true
}

func (job *work) stage(cfg *r.Config, view *r.Topology, in *r.Input, plan *r.Decision, kind string) {
	st := &job.State
	now := time.Now()
	if st.IncidentDeadline == nil {
		deadline := metav1.NewMicroTime(now.Add(cfg.GrowthTimeout).Truncate(time.Microsecond))
		st.IncidentDeadline, st.AttemptsRemaining = &deadline, attemptLimit
	}
	if !now.Before(st.IncidentDeadline.Time) || kind != r.Publish && st.AttemptsRemaining <= 0 {
		job.report(true, "IncidentExhausted")
		return
	}
	if st.Pending == nil {
		deadline := now.Add(cfg.ActionTimeout)
		if kind == r.Replace {
			deadline = now.Add(cfg.GrowthTimeout)
		}
		if deadline.After(st.IncidentDeadline.Time) {
			deadline = st.IncidentDeadline.Time
		}
		st.Pending = &api.Action{
			Kind: kind, ID: job.id, StartedAt: metav1.NewMicroTime(now.Truncate(time.Microsecond)),
			Deadline: metav1.NewMicroTime(deadline.Truncate(time.Microsecond)), Payload: plan.Payload, Removing: plan.Removing,
			Joining: slices.Clone(plan.Joining), Disruptive: plan.Disruptive,
		}
	}
	job.dispatch = &attempt{cfg: cfg, view: view, plan: plan, before: in.State}
	job.report(false, kind)
}

func (job *work) issue() {
	action := job.State.Pending
	action.Issued = true
	action.EvictionRetryAt = nil
	if action.Kind != r.Publish {
		job.State.AttemptsRemaining--
	}
	if action.Kind == r.Command {
		job.unverified()
	}
}

// A persisted deadline authorizes withdrawal of recorded offers only. A
// later confirmed loss still follows the normal command and verification path.
func (rec *Reconciler) diagnose(ctx context.Context, job *work, cfg *r.Config, view *r.Topology, reason string) {
	st := &job.State
	if st.Pending != nil || len(st.Admitted) == 0 {
		job.report(true, "DiagnosisUnavailable")
		return
	}
	now := time.Now()
	if st.DiagnosisDeadline == nil {
		deadline := metav1.NewMicroTime(now.Add(cfg.DiagnosisTimeout).Truncate(time.Microsecond))
		st.DiagnosisDeadline = &deadline
	}
	until := st.DiagnosisDeadline.Sub(now)
	if until > 0 {
		job.delay = min(job.delay, until)
		job.report(false, reason)
		return
	}
	job.report(true, "DiagnosisTimedOut")
	live, err := rec.config(ctx)
	if err != nil || live != *cfg || !rec.current(ctx, &job.Replica, view) {
		return
	}
	id := string(st.LeaderPodUID) + "/" + st.DiagnosisDeadline.UTC().Format(time.RFC3339Nano)
	done, err := rec.closeOffers(ctx, job, id)
	if err != nil {
		job.report(true, "DiagnosisWithdrawalFailed")
	} else if done {
		job.delay = cfg.ObservationInterval
	}
}
