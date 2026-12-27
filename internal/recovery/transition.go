// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

// Transition proposes one checkpoint. Action is empty for a status-only
// change, including the first write of a new intent.
type Transition struct {
	Next             *api.ReplicaStatus
	Action           string
	Reason           string
	Blocked          bool
	NeedsAdmission   bool
	ClearObservation bool
	RequeueAfter     time.Duration
}

// Plan has no clock, ID generator or client. A command proposal still needs
// live drain proof, a successful status write and a final check before send.
func Plan(current *api.ReplicaStatus, obs Observation, cfg *Config, now time.Time, id string) (Transition, error) {
	if current == nil || id == "" {
		return Transition{}, ErrCheckpoint
	}
	decision := Decide(current, obs, cfg, now)
	// A persisted withdrawal is limited to its offer, even while recovery is disabled.
	if current.Pending != nil && current.Pending.Kind == Withdraw {
		if decision.Step != Execute {
			return Suspend(current, decision.Reason, id, now), nil
		}
		return Transition{Next: current.DeepCopy(), Action: Withdraw, Reason: Withdraw, RequeueAfter: time.Second}, nil
	}
	if cfg == nil {
		return Suspend(current, decision.Reason, id, now), nil
	}
	if decision.Step != Withdraw && ServingRoute(current) && !obs.Published {
		return Suspend(current, "RoutingChanged", id, now), nil
	}
	if current.Pending != nil && current.IncidentDeadline == nil && decision.Step != Withdraw && decision.Step != Hold {
		return Suspend(current, "MissingIncidentBudget", id, now), nil
	}
	if exhausted(current, now) {
		switch decision.Step {
		case Execute, Launch, Replay, Renew, Reserve, Drain, Replace, Pause, Restore:
			decision = hold("IncidentExhausted")
		}
	}
	if obs.Unstable && decision.Step != Ready && decision.Step != Withdraw && decision.Step != Hold {
		decision = Decision{Step: Wait, Reason: "WaitingForWorkload"}
	}
	if current.Pending != nil && current.Pending.Kind == Resume &&
		(decision.Step == Hold || current.Pending.Issued && decision.Step == Wait) {
		return Suspend(current, decision.Reason, id, now), nil
	}

	next := current.DeepCopy()
	plan := Transition{Next: next, Reason: decision.Reason, RequeueAfter: cfg.ProgressInterval}
	switch decision.Step {
	case Execute, Launch, Replay:
		action := next.Pending
		switch action.Kind {
		case Pause, ScaleDown, ScaleUp, Bootstrap, Replace:
			next.AttemptsRemaining--
		}
		plan.Action, plan.Reason = action.Kind, action.Kind
		switch {
		case decision.Step == Launch:
			action.LaunchAuthorized = true
			plan.Action = Launch
		case decision.Step == Replay:
			action.RetrySlots = decision.Participants
			plan.Reason = "RetryingAbsentRecipients"
		case action.Kind == Pause || action.Kind == ScaleDown || action.Kind == ScaleUp:
			if action.Issued {
				return Transition{}, ErrCheckpoint
			}
			action.Issued = true
			plan.Reason = "CommandIssued"
		case action.Kind == Drain && current.Excluded != nil:
			action.Issued = true
		}
	default:
		if err := Stage(next, obs, &decision, cfg, id, now); err != nil {
			return Transition{}, err
		}
		plan.NeedsAdmission = decision.Step == Reserve || decision.Step == Drain && current.Excluded != nil
		switch decision.Step {
		case Hold, Ready:
			plan.Blocked = decision.Step == Hold
			plan.RequeueAfter = cfg.ObservationInterval
		case Wait, StopRepair:
			plan.Blocked = decision.Step == StopRepair
		default:
			plan.Reason = decision.Step
			if next.Pending != nil {
				plan.Reason = next.Pending.Kind
			}
		}
	}
	if a := next.Pending; a != nil && a.Deadline.After(now) {
		plan.RequeueAfter = min(plan.RequeueAfter, a.Deadline.Sub(now))
	}
	if !decision.RecheckAt.IsZero() {
		plan.RequeueAfter = min(plan.RequeueAfter, max(time.Millisecond, decision.RecheckAt.Sub(now)))
	}
	return plan, nil
}

// Suspend preserves in-flight commands and retracts only a provisional offer.
func Suspend(current *api.ReplicaStatus, reason, id string, now time.Time) Transition {
	next := current.DeepCopy()
	switch PhaseOf(next) {
	case Reserving:
		CancelClaim(next)
	case Resume:
		Retract(next, id, now)
	}
	return Transition{
		Next: next, Blocked: true, ClearObservation: true, Reason: reason, RequeueAfter: 5 * time.Second,
	}
}

// ServingRoute remains true for a planned drain until the first close is authorized.
func ServingRoute(st *api.ReplicaStatus) bool {
	switch PhaseOf(st) {
	case ServingFull, ServingReduced, Reserving, Replace:
		return true
	case Drain:
		return st.Excluded != nil && !st.Pending.Issued
	default:
		return false
	}
}
