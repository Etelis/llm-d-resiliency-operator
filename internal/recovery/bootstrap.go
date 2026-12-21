// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

func emptyHistory(status *api.GroupStatus) bool {
	return len(status.Admitted) == 0 && status.Excluded == nil && status.Confirming == nil &&
		status.Reservation == nil && status.RouteID == "" && status.LastCommandID == ""
}

func bootstrapAllowed(status *api.GroupStatus, snap *Snapshot) bool {
	if !emptyHistory(status) || status.Pending != nil || status.DrainID != "" || len(snap.Samples) < 2 {
		return false
	}
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		if !sample.CanBootstrap || sample.State != Standby || sample.Member.Instance != "" ||
			sample.Member.RestartCount != 0 || sample.Member.Address == "" {
			return false
		}
	}
	return true
}

// Only the original full roster may join the initial round. A replacement
// must wait for growth even if its predecessor never acknowledged launch.
func bootProgress(status *api.GroupStatus, obs *Observation, now time.Time) Decision {
	action := status.Pending
	if !emptyHistory(status) || status.DrainID != action.ID || action.ID == "" || action.Issued ||
		!action.Deadline.After(action.StartedAt.Time) || action.StartedAt.IsZero() ||
		len(action.Joining) != len(obs.Snapshot.Samples) {
		return hold("InvalidBootstrap")
	}
	if obs.Started.Before(action.StartedAt.Time) {
		return Decision{Step: Wait, Reason: "AwaitingFreshSample"}
	}
	ready, launch := true, false
	for i := range action.Joining {
		member := action.Joining[i]
		sample := &obs.Snapshot.Samples[i]
		if member.Instance != "" || member.Address == "" || member.RestartCount != 0 || !sample.CanBootstrap {
			return hold("BootstrapDisabled")
		}
		if sample.State == Standby {
			launch = true
		} else {
			member.Instance = action.ID
		}
		if sample.Member != member {
			return hold("BootstrapMemberChanged")
		}
		switch sample.State {
		case Serving:
		case Standby, Starting:
			ready = false
		default:
			return hold("BootstrapFailed")
		}
	}
	if ready {
		return Decision{Step: Commit}
	}
	if !now.Before(action.Deadline.Time) {
		return hold("BootstrapTimedOut")
	}
	if launch {
		return Decision{Step: Execute}
	}
	return Decision{Step: Wait, Reason: "StartingMembers"}
}
