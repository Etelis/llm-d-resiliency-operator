// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"

// An active phase has the name of its pending action. The other phases
// describe the membership and route between actions.
type Phase string

const (
	Unbound        Phase = "Unbound"
	ServingFull    Phase = "ServingFull"
	ServingReduced Phase = "ServingReduced"
	Reserving      Phase = "Reserving"
	Revoked        Phase = "Revoked"
	Invalid        Phase = "Invalid"
)

// PhaseOf derives the recovery phase from a single checkpoint. Health and
// conditions are observations and cannot authorize a transition.
func PhaseOf(st *api.ReplicaStatus) Phase {
	if st == nil {
		return Invalid
	}
	action := st.Pending
	if action != nil && !validAction(action, st.LastCommandID) {
		return Invalid
	}
	if len(st.Admitted) == 0 {
		switch {
		case st.Excluded != nil || st.GrowthClaim != "" || st.RouteID != "" || st.LastCommandID != "":
			return Invalid
		case action == nil && st.DrainID == "":
			return Unbound
		case action != nil && action.Kind == Bootstrap && action.ID == st.DrainID && len(action.Joining) > 0:
			return Bootstrap
		default:
			return Invalid
		}
	}
	if !validRoster(st) ||
		st.GrowthClaim != "" && st.GrowthClaim != api.GrowthPending && st.GrowthClaim != api.GrowthAdmitted {
		return Invalid
	}
	if action == nil {
		return betweenActions(st)
	}
	return pendingPhase(st, action)
}

func validAction(action *api.Action, last string) bool {
	resize := action.Kind == ScaleDown || action.Kind == ScaleUp
	return action.ID != "" && action.ID != last && !action.StartedAt.IsZero() &&
		(action.Kind == Withdraw || action.Deadline.After(action.StartedAt.Time)) &&
		(!action.Issued || resize || action.Kind == Pause || action.Kind == Drain || action.Kind == Resume) &&
		(!action.LaunchAuthorized || action.Kind == ScaleUp && action.Issued) &&
		(len(action.Completed) == 0 || resize && action.Issued) &&
		(len(action.RetrySlots) == 0 || action.Issued && (resize || action.Kind == Pause)) &&
		(len(action.Participants) == 0 || action.Kind == Pause) &&
		(action.Removing == 0 || action.Kind == Drain || action.Kind == Pause || action.Kind == ScaleDown) &&
		(action.OfferID == "" || action.Kind == Withdraw)
}

func validRoster(st *api.ReplicaStatus) bool {
	leader := st.Admitted[0].Pod
	if st.LeaderPodUID != "" && leader.UID != st.LeaderPodUID || st.LeaderPodName != "" && leader.Name != st.LeaderPodName {
		return false
	}
	size := len(st.Admitted)
	if lost := st.Excluded; lost != nil {
		if lost.Slot <= 0 || int(lost.Slot) > size {
			return false
		}
		size++
	}
	for i := range st.Admitted {
		slot := i
		if st.Excluded != nil && slot >= int(st.Excluded.Slot) {
			slot++
		}
		if int(st.Admitted[i].Slot) != slot {
			return false
		}
	}
	return st.Size == 0 || int(st.Size) == size
}

func betweenActions(st *api.ReplicaStatus) Phase {
	switch {
	case st.DrainID != "":
		if st.RouteID == "" && st.GrowthClaim == "" {
			return Revoked
		}
	case st.RouteID == "":
		return Invalid
	case st.GrowthClaim == "" && st.Excluded == nil:
		return ServingFull
	case st.GrowthClaim == "":
		return ServingReduced
	case st.GrowthClaim == api.GrowthPending && st.Excluded != nil:
		return Reserving
	}
	return Invalid
}

func pendingPhase(st *api.ReplicaStatus, action *api.Action) Phase {
	open := st.RouteID != "" && st.DrainID == ""
	closed := st.DrainID != "" && st.RouteID == ""
	growing := st.Excluded != nil && st.GrowthClaim == api.GrowthAdmitted
	shrinking := st.Excluded == nil && UnavailableMember(st) != nil
	if st.GrowthClaim == api.GrowthPending {
		return Invalid
	}
	if action.Kind == ScaleUp || action.Kind == Drain && st.Excluded != nil {
		if !growing || len(action.Joining) != 1 || action.Joining[0].Slot != st.Excluded.Slot || action.Removing != 0 {
			return Invalid
		}
	} else if len(action.Joining) != 0 {
		return Invalid
	}
	switch action.Kind {
	case Drain:
		if open && (growing || shrinking && !action.Issued && st.GrowthClaim == "") {
			return Drain
		}
	case Pause, ScaleDown:
		if closed && shrinking {
			return Phase(action.Kind)
		}
	case ScaleUp, Verify, Resume:
		if closed {
			return Phase(action.Kind)
		}
	case Replace:
		if open && st.Excluded != nil && st.GrowthClaim == "" {
			return Replace
		}
	case Withdraw:
		if action.OfferID != "" && (action.OfferID == st.RouteID || closed) {
			return Withdraw
		}
	}
	return Invalid
}
