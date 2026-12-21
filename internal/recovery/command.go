// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"slices"
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

func diagnosis(status *api.GroupStatus, snap *Snapshot, now time.Time) Decision {
	peers, lost, reason := split(snap, status.Admitted)
	if reason != "" || lost == nil || !slices.Equal(peers, status.Pending.Target) {
		return hold("FaultChanged")
	}
	for _, member := range peers {
		sample := &snap.Samples[member.Slot]
		if sample.SuspectWorker != 0 && sample.SuspectWorker != int(lost.Slot) {
			return hold("ConflictingDiagnosis")
		}
		if sample.State == Diagnosing {
			if !now.Before(status.Pending.Deadline.Time) {
				return hold("DiagnosisTimedOut")
			}
			return Decision{Step: Wait, Reason: "AwaitingDiagnosis"}
		}
	}
	return Decision{}
}

func command(status *api.GroupStatus, snap *Snapshot, now time.Time) Decision {
	action := status.Pending
	if action.Kind == ScaleUp {
		return grow(status, snap, now)
	}
	peers, lost, reason := split(snap, status.Admitted)
	if reason != "" || status.Excluded != nil || lost == nil || !slices.Equal(peers, action.Target) {
		return hold("FaultChanged")
	}
	if action.Kind == ScaleDown {
		if !action.Issued && !snap.matches(peers, Waiting, Paused) {
			return hold("PauseUnproven")
		}
		return resize(action, snap, peers, true, now)
	}
	var toPause []int32
	for _, member := range peers {
		sample := &snap.Samples[member.Slot]
		if sample.State == Serving {
			toPause = append(toPause, member.Slot)
		}
		// A concurrent fault can park the same participant before it handles
		// the pause. The resize requires the same idle proof for either state.
		if action.Issued && slices.Contains(action.Participants, member.Slot) && sample.State != Paused && sample.State != Waiting {
			return waiting(action, now)
		}
	}
	if action.Issued {
		if len(toPause) > 0 {
			return hold("UnexpectedServingMember")
		}
		return Decision{Step: Commit}
	}
	if !slices.Equal(action.Participants, toPause) {
		for _, slot := range toPause {
			if !slices.Contains(action.Participants, slot) {
				return hold("ParticipantsChanged")
			}
		}
		if !now.Before(action.Deadline.Time) {
			return hold("ActionTimedOut")
		}
		return Decision{Step: Retarget, Participants: toPause}
	}
	if len(toPause) == 0 {
		return Decision{Step: Commit}
	}
	if !now.Before(action.Deadline.Time) {
		return hold("ActionTimedOut")
	}
	return Decision{Step: Execute}
}

func grow(status *api.GroupStatus, snap *Snapshot, now time.Time) Decision {
	action, lost := status.Pending, status.Excluded
	if lost == nil || lost.Slot <= 0 || int(lost.Slot) >= len(action.Target) || len(action.Target) != len(snap.Samples) ||
		len(status.Admitted)+1 != len(action.Target) {
		return hold("InvalidGrowth")
	}
	cursor := 0
	for i, m := range action.Target {
		if int(m.Slot) != i {
			return hold("InvalidGrowth")
		}
		if m.Slot == lost.Slot {
			continue
		}
		if cursor >= len(status.Admitted) || m != status.Admitted[cursor] {
			return hold("SurvivorsChanged")
		}
		cursor++
	}
	candidate := action.Target[lost.Slot]
	current := snap.Samples[lost.Slot]
	if !action.Issued && candidate != current.Member {
		if next := reduced(status, snap); next.Step == Wait || next.Step == Drain {
			return Decision{Step: Restore}
		}
	}
	if candidate.Pod.UID == lost.Pod.UID || candidate.ContainerID == lost.ContainerID || candidate.Instance != "" {
		return hold("InvalidStandby")
	}
	if action.Issued && current.Member.Instance == action.ID {
		candidate.Instance = action.ID
	}
	if candidate != current.Member {
		return hold("StandbyChanged")
	}
	standby := current.State == Standby && current.Member.Instance == ""
	if !action.Issued && (!standby || !snap.matches(status.Admitted, Serving)) {
		return hold("StandbyUnproven")
	}
	if !standby && (current.Member.Instance != action.ID || current.State != Starting && current.State != Serving) {
		return hold("LaunchUnproven")
	}
	return resize(action, snap, status.Admitted, current.State == Serving, now)
}

func waiting(action *api.Action, now time.Time) Decision {
	if !now.Before(action.Deadline.Time) {
		return hold("OutcomeUnknown")
	}
	return Decision{Step: Wait, Reason: "AwaitingCommand"}
}

func resize(action *api.Action, snap *Snapshot, peers []api.Member, joined bool, now time.Time) Decision {
	if !action.Issued {
		if !now.Before(action.Deadline.Time) {
			return hold("ActionTimedOut")
		}
		return Decision{Step: Execute}
	}
	done := make([]int32, 0, len(peers))
	allAccepted := true
	for _, member := range peers {
		sample := &snap.Samples[member.Slot]
		if sample.State == Terminal || sample.CommandState == Failed {
			return hold("CommandFailed")
		}
		completed := slices.Contains(action.Completed, member.Slot)
		if completed && (sample.CommandState == Running || sample.CommandID != "" && sample.CommandID != action.ID) {
			return hold("CommandRegressed")
		}
		if sample.CommandID == action.ID && sample.CommandState == Succeeded {
			completed = true
		}
		if completed && sample.CommandState != Running &&
			(sample.CommandID == "" || sample.CommandID == action.ID && sample.CommandState == Succeeded) {
			done = append(done, member.Slot)
		} else if sample.CommandID != action.ID || sample.CommandState != Running {
			allAccepted = false
		}
	}
	if len(done) == len(peers) && joined && snap.matches(peers, Serving) {
		return Decision{Step: Commit}
	}
	if !slices.Equal(done, action.Completed) {
		return Decision{Step: Record, Completed: done}
	}
	if len(done) == len(peers) && joined {
		if !now.Before(action.Deadline.Time) {
			return hold("UnhealthyAfterResize")
		}
		return Decision{Step: Wait, Reason: "AwaitingHealthyMembers"}
	}
	if allAccepted && action.Kind == ScaleUp && now.Before(action.Deadline.Time) {
		for _, m := range action.Target {
			if snap.Samples[m.Slot].State == Standby {
				return Decision{Step: Launch}
			}
		}
	}
	return waiting(action, now)
}
