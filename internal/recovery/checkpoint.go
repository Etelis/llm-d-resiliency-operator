// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"errors"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

var ErrCheckpoint = errors.New("invalid recovery checkpoint")

func intent(kind, id string, cfg *Config, now time.Time, joining ...api.Member) *api.Action {
	timeout := cfg.ActionTimeout
	if kind == ScaleUp || kind == Replace || kind == Bootstrap {
		timeout = cfg.GrowthTimeout
	}
	return &api.Action{
		Kind: kind, ID: id, StartedAt: metav1.NewMicroTime(now),
		Deadline: metav1.NewMicroTime(now.Add(timeout)), Joining: slices.Clone(joining),
	}
}

// Stage records a decision. A command can only be sent by the reconcile
// that successfully changes its intent from unissued to issued.
func Stage(status *api.GroupStatus, obs Observation, decision *Decision, cfg *Config, id string, now time.Time) error {
	switch decision.Step {
	case Ready:
		status.Confirming = nil
		CancelClaim(status)
	case Confirm:
		if status.Pending == nil {
			CancelClaim(status)
		}
		previous := status.Confirming
		if previous == nil || previous.Member != decision.Target[0] || obs.Since.Truncate(time.Microsecond).After(previous.Since.Time) {
			status.Confirming = &api.Fault{Member: decision.Target[0], Since: metav1.NewMicroTime(obs.Started)}
		}
	case Reserve:
		if status.Pending != nil || status.GrowthClaim != "" || status.Excluded == nil || status.RouteID == "" {
			return ErrCheckpoint
		}
		status.GrowthClaim = api.GrowthPending
	case Bootstrap:
		status.DrainID = id
		status.Pending = intent(Bootstrap, id, cfg, now, decision.Target...)
	case Adopt:
		status.DrainID = id
		status.Admitted = slices.Clone(decision.Target)
		status.Pending = intent(Verify, id, cfg, now)
	case StopRepair:
		if !canStop(status) {
			return ErrCheckpoint
		}
		status.Pending, status.Confirming = nil, nil
		status.GrowthClaim = ""
	case Withdraw:
		if !canWithdraw(status) || len(status.Admitted) == 0 {
			return ErrCheckpoint
		}
		if prior := status.Pending; prior != nil && prior.Kind == Drain {
			status.DrainID = prior.ID
		}
		status.Pending = intent(Withdraw, id, cfg, now)
		status.Pending.OfferID = status.RouteID
	case Drain, Replace:
		if decision.Step == Drain && status.Excluded != nil {
			if status.GrowthClaim != api.GrowthPending || len(decision.Target) != 1 {
				return ErrCheckpoint
			}
			status.GrowthClaim = api.GrowthAdmitted
		}
		status.Pending = intent(decision.Step, id, cfg, now, decision.Target...)
	case Restore:
		if status.Pending == nil || status.Pending.Kind != ScaleUp || status.Pending.Issued || status.Excluded == nil {
			return ErrCheckpoint
		}
		status.Pending = intent(Verify, id, cfg, now)
	case Pause:
		if status.Pending == nil || status.Pending.Kind != Verify || status.Confirming == nil ||
			status.GrowthClaim != api.GrowthAdmitted {
			return ErrCheckpoint
		}
		status.Pending = pauseIntent(decision.Target, obs.Snapshot, cfg, id, now)
	case Renew:
		action := status.Pending
		if action == nil || !renewable(action) {
			return ErrCheckpoint
		}
		action.StartedAt = metav1.NewMicroTime(now)
		action.Deadline = intent(action.Kind, action.ID, cfg, now).Deadline
	case Retarget:
		status.Pending.Participants = slices.Clone(decision.Participants)
	case Record:
		status.Pending.Completed = slices.Clone(decision.Completed)
	case Commit:
		return Finish(status, obs.Snapshot, cfg, id, now)
	case Hold, Wait:
		if status.Pending == nil {
			CancelClaim(status)
		}
	default:
		return ErrCheckpoint
	}
	return nil
}

// CancelClaim can only abandon a request that never authorized a drain.
func CancelClaim(status *api.GroupStatus) {
	if status.GrowthClaim == api.GrowthPending {
		status.GrowthClaim = ""
	}
}

// Finish consumes positive evidence from the engine or executor and
// checkpoints the next action in the same status write.
func Finish(status *api.GroupStatus, snap *Snapshot, cfg *Config, id string, now time.Time) error {
	action := status.Pending
	if action == nil || action.ID == "" || id == "" || id == action.ID {
		return ErrCheckpoint
	}
	switch action.Kind {
	case Bootstrap:
		status.Admitted = slots(snap.Samples)
		status.Pending = intent(Verify, id, cfg, now)
	case Drain:
		status.RouteID = ""
		status.DrainID = action.ID
		if status.Excluded != nil {
			if len(action.Joining) == 1 && snap.matches(action.Joining, Standby) && snap.matches(status.Admitted, Serving) {
				status.Pending = intent(ScaleUp, id, cfg, now, action.Joining...)
			} else {
				status.Pending = intent(Verify, id, cfg, now)
			}
			return nil
		}
		status.Pending = pauseIntent(Survivors(status), snap, cfg, id, now)
	case Pause:
		status.Pending = intent(ScaleDown, id, cfg, now)
	case ScaleDown, ScaleUp:
		if action.Kind == ScaleDown {
			survivors, lost, reason := split(effective(status, snap), status.Admitted)
			if reason != "" || lost == nil || status.Confirming == nil || *lost != status.Confirming.Member {
				return ErrCheckpoint
			}
			old := *lost
			status.Excluded = &old
			status.Confirming = nil
			status.Admitted = slices.Clone(survivors)
		} else {
			status.Admitted = slots(snap.Samples)
			status.Excluded = nil
		}
		status.LastCommandID = action.ID
		status.Pending = intent(Verify, id, cfg, now)
	case Verify:
		status.Confirming = nil
		status.Pending = intent(Resume, id, cfg, now)
	case Resume:
		status.RouteID = action.ID
		status.DrainID = ""
		status.Pending = nil
		status.GrowthClaim = ""
	case Replace:
		status.Pending = nil
	case Withdraw:
		if action.OfferID == "" || len(status.Admitted) == 0 {
			return ErrCheckpoint
		}
		if status.RouteID == "" {
			status.Pending = intent(Verify, id, cfg, now)
		} else {
			if status.RouteID != action.OfferID {
				return ErrCheckpoint
			}
			status.RouteID, status.Pending, status.Confirming = "", nil, nil
			status.GrowthClaim = ""
		}
		status.DrainID = action.ID
	default:
		return ErrCheckpoint
	}
	return nil
}

// Retract invalidates a provisional offer before closing its Pod gates.
func Retract(status *api.GroupStatus, id string, now time.Time) {
	offer := status.Pending
	status.Pending = &api.Action{
		Kind: Withdraw, ID: id, OfferID: offer.ID,
		StartedAt: metav1.NewMicroTime(now), Deadline: offer.Deadline,
	}
}

func renewable(action *api.Action) bool {
	if action.Issued {
		return false
	}
	switch action.Kind {
	case Drain, Verify, Pause, ScaleDown, ScaleUp:
		return true
	default:
		return false
	}
}

func pauseIntent(peers []api.Member, snap *Snapshot, cfg *Config, id string, now time.Time) *api.Action {
	action := intent(Pause, id, cfg, now)
	for _, peer := range peers {
		if snap.Samples[peer.Slot].State == Serving {
			action.Participants = append(action.Participants, peer.Slot)
		}
	}
	return action
}
