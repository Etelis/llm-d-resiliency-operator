// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"slices"
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

func diagnosis(status *api.ReplicaStatus, snap *Snapshot, now time.Time) Decision {
	peers, lost, reason := split(snap, status.Admitted)
	if reason != "" || lost == nil || lost.Slot != status.Pending.Removing {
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

func command(status *api.ReplicaStatus, snap *Snapshot, now time.Time) Decision {
	action := status.Pending
	if action.Kind == ScaleUp {
		return grow(status, snap, now)
	}
	peers, lost, reason := split(snap, status.Admitted)
	if reason != "" || status.Excluded != nil || lost == nil || lost.Slot != status.Pending.Removing {
		return hold("FaultChanged")
	}
	if action.Kind == ScaleDown {
		if !action.Issued && !snap.matches(peers, Waiting, Paused) {
			return hold("PauseUnproven")
		}
		return resize(status, snap, peers, true, now)
	}
	var toPause, missing []int32
	unsettled := false
	for _, member := range peers {
		sample := &snap.Samples[member.Slot]
		if sample.State == Serving {
			toPause = append(toPause, member.Slot)
		}
		if action.Issued && slices.Contains(action.Participants, member.Slot) {
			if sample.AbsentID == action.ID && sample.PauseID == "" {
				missing = append(missing, member.Slot)
			} else if sample.PauseID != action.ID || sample.State != Paused && sample.State != Waiting {
				unsettled = true
			}
		} else if action.Issued && sample.State == Serving {
			return hold("UnexpectedServingMember")
		}
	}
	if action.Issued {
		if len(missing) > 0 || unsettled {
			return retryAbsent(action, now, missing)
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

func grow(status *api.ReplicaStatus, snap *Snapshot, now time.Time) Decision {
	action, lost := status.Pending, status.Excluded
	if lost == nil || lost.Slot <= 0 || int(lost.Slot) >= len(snap.Samples) || len(status.Admitted)+1 != len(snap.Samples) ||
		len(action.Joining) != 1 || action.Joining[0].Slot != lost.Slot ||
		slices.ContainsFunc(status.Admitted, func(m api.Member) bool { return m.Slot == lost.Slot }) {
		return hold("InvalidGrowth")
	}
	candidate := action.Joining[0]
	current := snap.Samples[lost.Slot]
	if !action.Issued && (candidate != current.Member || current.State != Standby) {
		if next := reduced(status, snap); next.Step == Wait || next.Step == Drain {
			return Decision{Step: Restore}
		}
	}
	if candidate.Pod.UID == lost.Pod.UID || candidate.ContainerID == lost.ContainerID || candidate.Instance != "" {
		return hold("InvalidStandby")
	}
	if action.LaunchAuthorized && current.Member.Instance == action.ID {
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
	if current.State == Serving && (current.MembershipEpoch != action.ID || current.RosterDigest != action.TargetDigest) {
		return hold("JoinUnproven")
	}
	return resize(status, snap, status.Admitted, current.State == Serving, now)
}

func waiting(action *api.Action, now time.Time) Decision {
	if !now.Before(action.Deadline.Time) {
		return hold("OutcomeUnknown")
	}
	return Decision{Step: Wait, Reason: "AwaitingCommand"}
}

func resize(status *api.ReplicaStatus, snap *Snapshot, peers []api.Member, joined bool, now time.Time) Decision {
	action := status.Pending
	if !action.Issued {
		if !now.Before(action.Deadline.Time) {
			return hold("ActionTimedOut")
		}
		return Decision{Step: Execute}
	}
	done := make([]int32, 0, len(peers))
	var missing []int32
	allPrepared, canReplay := true, !action.LaunchAuthorized
	for _, member := range peers {
		sample := &snap.Samples[member.Slot]
		if sample.State == Terminal || sample.CommandState == Failed {
			return hold("CommandFailed")
		}
		completed := sample.CommandID == action.ID && sample.CommandState == Succeeded
		if slices.Contains(action.Completed, member.Slot) && !completed {
			return hold("CommandRegressed")
		}
		if completed {
			if sample.MembershipEpoch != action.ID || sample.RosterDigest != action.TargetDigest {
				return hold("RosterMismatch")
			}
			done = append(done, member.Slot)
			allPrepared = false
			canReplay = false
			continue
		}
		if sample.MembershipEpoch != action.ExpectedEpoch || sample.RosterDigest != status.RosterDigest {
			return hold("RosterMismatch")
		}
		if sample.CommandID != action.ID || sample.CommandState != Running || !sample.Prepared ||
			sample.TargetDigest != action.TargetDigest || sample.State != Serving {
			allPrepared = false
		}
		if sample.AbsentID == action.ID && sample.CommandID != action.ID &&
			(action.Kind == ScaleUp && sample.State == Serving ||
				action.Kind == ScaleDown && (sample.State == Paused || sample.State == Waiting)) {
			missing = append(missing, member.Slot)
		} else if sample.CommandID != action.ID || sample.CommandState != Running || sample.Prepared ||
			sample.TargetDigest != action.TargetDigest {
			canReplay = false
		}
	}
	if len(missing) > 0 && !canReplay {
		return hold("InconsistentReceipts")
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
	if allPrepared && action.Kind == ScaleUp && now.Before(action.Deadline.Time) &&
		snap.Samples[action.Joining[0].Slot].State == Standby {
		return Decision{Step: Launch}
	}
	return retryAbsent(action, now, missing)
}
