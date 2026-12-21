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

func intent(kind, id string, members []api.Member, cfg *Config, now time.Time) *api.Action {
	timeout := cfg.ActionTimeout
	if kind == ScaleUp || kind == Replace || kind == Bootstrap {
		timeout = cfg.GrowthTimeout
	}
	return &api.Action{
		Kind: kind, ID: id, ConfigVersion: cfg.Version, StartedAt: metav1.NewMicroTime(now),
		Deadline: metav1.NewMicroTime(now.Add(timeout)), Target: slices.Clone(members),
	}
}

// Stage records a decision. A command can only be sent by the reconcile
// that successfully changes its intent from unissued to issued.
func Stage(status *api.GroupStatus, obs Observation, decision *Decision, cfg *Config, id string, now time.Time) error {
	switch decision.Step {
	case Ready:
		status.Confirming = nil
		Release(status)
	case Confirm:
		if status.Pending == nil {
			Release(status)
		}
		previous := status.Confirming
		if previous == nil || previous.Member != decision.Target[0] || obs.Since.Truncate(time.Microsecond).After(previous.Since.Time) {
			status.Confirming = &api.Fault{Member: decision.Target[0], Since: metav1.NewMicroTime(obs.Started)}
		}
	case Reserve:
		if status.Reservation == nil {
			status.Reservation = &api.Reservation{ID: id}
		}
	case Bootstrap:
		status.DrainID = id
		status.Pending = intent(Bootstrap, id, decision.Target, cfg, now)
	case Adopt:
		status.DrainID = id
		status.Admitted = slices.Clone(decision.Target)
		status.Pending = intent(Verify, id, status.Admitted, cfg, now)
	case StopRepair:
		if !canStop(status) {
			return ErrCheckpoint
		}
		status.Pending, status.Confirming = nil, nil
		Release(status)
	case Withdraw:
		if !canWithdraw(status) || len(status.Admitted) == 0 {
			return ErrCheckpoint
		}
		if prior := status.Pending; prior != nil && prior.Kind == Drain {
			status.DrainID = prior.ID
		}
		status.Pending = intent(Withdraw, id, status.Admitted, cfg, now)
		status.Pending.OfferID = status.RouteID
	case Drain, Replace:
		status.Pending = intent(decision.Step, id, decision.Target, cfg, now)
	case Restore:
		if status.Pending == nil || status.Pending.Kind != ScaleUp || status.Pending.Issued || status.Excluded == nil {
			return ErrCheckpoint
		}
		status.Pending = intent(Verify, id, status.Admitted, cfg, now)
	case Pause:
		if status.Pending == nil || status.Pending.Kind != Verify || status.Confirming == nil || status.Reservation == nil {
			return ErrCheckpoint
		}
		status.Pending = pauseIntent(decision.Target, obs.Snapshot, cfg, id, now)
	case Renew:
		action := status.Pending
		if action == nil || !renewable(action) {
			return ErrCheckpoint
		}
		action.StartedAt = metav1.NewMicroTime(now)
		action.Deadline = intent(action.Kind, action.ID, nil, cfg, now).Deadline
	case Retarget:
		status.Pending.Participants = slices.Clone(decision.Participants)
	case Record:
		status.Pending.Completed = slices.Clone(decision.Completed)
	case Commit:
		return Finish(status, obs.Snapshot, cfg, id, now)
	case Hold, Wait:
		if status.Pending == nil {
			Release(status)
		}
	default:
		return ErrCheckpoint
	}
	return nil
}

func Release(status *api.GroupStatus) {
	if status.Reservation != nil {
		status.Reservation.Releasing = true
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
		status.Pending = intent(Verify, id, status.Admitted, cfg, now)
	case Drain:
		status.RouteID = ""
		status.DrainID = action.ID
		if status.Excluded != nil {
			if snap.matches(action.Target) {
				status.Pending = intent(ScaleUp, id, action.Target, cfg, now)
			} else {
				status.Pending = intent(Verify, id, status.Admitted, cfg, now)
			}
			return nil
		}
		status.Pending = pauseIntent(action.Target, snap, cfg, id, now)
	case Pause:
		status.Pending = intent(ScaleDown, id, action.Target, cfg, now)
	case ScaleDown, ScaleUp:
		if action.Kind == ScaleDown {
			survivors, lost, reason := split(effective(status, snap), status.Admitted)
			if reason != "" || lost == nil || !slices.Equal(survivors, action.Target) {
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
		status.Pending = intent(Verify, id, status.Admitted, cfg, now)
	case Verify:
		status.Confirming = nil
		status.Pending = intent(Resume, id, status.Admitted, cfg, now)
	case Resume:
		status.RouteID = action.ID
		status.DrainID = ""
		status.Pending = nil
		Release(status)
	case Replace:
		status.Pending = nil
	case Withdraw:
		if action.OfferID == "" || !slices.Equal(action.Target, status.Admitted) {
			return ErrCheckpoint
		}
		if status.RouteID == "" {
			status.Pending = intent(Verify, id, status.Admitted, cfg, now)
		} else {
			if status.RouteID != action.OfferID {
				return ErrCheckpoint
			}
			status.RouteID, status.Pending, status.Confirming = "", nil, nil
			Release(status)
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
		Kind: Withdraw, ID: id, OfferID: offer.ID, Target: slices.Clone(offer.Target),
		ConfigVersion: offer.ConfigVersion, StartedAt: metav1.NewMicroTime(now), Deadline: offer.Deadline,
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
	action := intent(Pause, id, peers, cfg, now)
	for _, peer := range peers {
		if snap.Samples[peer.Slot].State == Serving {
			action.Participants = append(action.Participants, peer.Slot)
		}
	}
	return action
}
