// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	Hold       = "Hold"
	Wait       = "Wait"
	Confirm    = "Confirm"
	Reserve    = "Reserve"
	Ready      = "Ready"
	Adopt      = "Adopt"
	Bootstrap  = "Bootstrap"
	Drain      = "Drain"
	Pause      = "Pause"
	ScaleDown  = "ScaleDown"
	ScaleUp    = "ScaleUp"
	Verify     = "Verify"
	Resume     = "Resume"
	Replace    = "Replace"
	Withdraw   = "Withdraw"
	StopRepair = "StopRepair"
	Retarget   = "Retarget"
	Renew      = "Renew"
	Restore    = "RestoreReduced"
	Commit     = "Commit"
	Execute    = "Execute"
	Record     = "Record"
	Launch     = "Launch"
)

type Decision struct {
	Step         string
	Reason       string
	Target       []api.Member
	Completed    []int32
	Participants []int32
}

func hold(reason string) Decision { return Decision{Step: Hold, Reason: reason} }

func slots(samples []Sample) []api.Member {
	result := make([]api.Member, len(samples))
	for i := range samples {
		result[i] = samples[i].Member
	}
	return result
}

func replacing(status *api.GroupStatus, sample *Sample) bool {
	lost, member := status.Excluded, sample.Member
	return lost != nil && status.Pending != nil && status.Pending.Kind == Replace &&
		member.Slot == lost.Slot && member.Pod.Name == lost.Pod.Name && member.Pod.UID != "" && member.Pod.UID != lost.Pod.UID &&
		sample.State == Unknown && !sample.LayoutVerified && member.Instance == "" &&
		sample.CommandID == "" && sample.CommandState == ""
}

func (snap *Snapshot) valid(status *api.GroupStatus) bool {
	if snap == nil || len(snap.Samples) == 0 || len(snap.Samples) != snap.Expected {
		return false
	}
	seen := map[types.UID]bool{}
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		m := sample.Member
		if int(m.Slot) != i {
			return false
		}
		if sample.State == Missing && status.Excluded != nil && status.Excluded.Slot == m.Slot || replacing(status, sample) {
			continue
		}
		if !sample.LayoutVerified || m.Pod.UID == "" || m.Pod.Name == "" || m.ContainerID == "" || seen[m.Pod.UID] ||
			sample.State == Unknown || sample.State == "" || m.Instance == "" && sample.State != Standby {
			return false
		}
		seen[m.Pod.UID] = true
	}
	return true
}

func (snap *Snapshot) matches(members []api.Member, states ...string) bool {
	if len(members) == 0 {
		return false
	}
	for i, member := range members {
		if member.Slot < 0 || int(member.Slot) >= len(snap.Samples) || i > 0 && members[i-1].Slot >= member.Slot {
			return false
		}
		sample := &snap.Samples[member.Slot]
		if sample.Member != member || len(states) > 0 && !slices.Contains(states, sample.State) {
			return false
		}
	}
	return true
}

func foreign(status *api.GroupStatus, snap *Snapshot) bool {
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		// The removed instance never received the shrink. Its final completed
		// request can be from the previous round.
		if status.Excluded != nil && sample.Member == *status.Excluded && sample.State == Terminal &&
			sample.CommandState == Succeeded && sample.CommandID != "" {
			continue
		}
		if status.Pending != nil && status.Pending.Issued && sample.CommandID == status.Pending.ID &&
			(status.Pending.Kind == ScaleDown || status.Pending.Kind == ScaleUp) {
			continue
		}
		if sample.CommandID != "" && sample.CommandID != status.LastCommandID || sample.CommandState == Running ||
			sample.CommandState == Failed || sample.CommandState != "" && sample.CommandID == "" {
			return true
		}
	}
	return false
}

// Decide uses only the checkpoint, a matched observation and an explicit time.
// It never infers a successful resize from healthy peers alone.
func Decide(status *api.GroupStatus, obs Observation, cfg *Config, now time.Time) Decision {
	if cfg == nil || obs.Since.IsZero() || obs.Started.Before(obs.Since) || obs.Started.After(now) {
		return hold("InvalidObservationTime")
	}
	original := obs.Snapshot
	snap := effective(status, original)
	obs.Snapshot = snap
	reason := terminalLoss(status, snap)
	confirmedLoss := reason != "" && cfg.ConfirmWindow > 0 && !obs.Started.Before(obs.Since.Add(cfg.ConfirmWindow))
	// Closing our exact offer only needs proof of the terminal losses.
	// An unrelated peer may be unreachable. Repairs still need the full roster.
	if confirmedLoss && canWithdraw(status) {
		return Decision{Step: Withdraw, Reason: reason}
	}
	if !snap.valid(status) {
		return hold("UnprovenMembership")
	}
	if foreign(status, snap) {
		return hold("ForeignCommand")
	}
	if len(status.Admitted) == 0 {
		if status.Pending != nil && status.Pending.Kind == Bootstrap {
			return bootProgress(status, &obs, now)
		}
		all := slots(snap.Samples)
		if bootstrapAllowed(status, snap) {
			return Decision{Step: Bootstrap, Target: all}
		}
		if status.Reservation != nil || status.Pending != nil || status.Excluded != nil ||
			status.RouteID != "" || status.DrainID != "" ||
			status.LastCommandID != "" || !snap.matches(all, Serving) {
			return hold("ReconstructionRequired")
		}
		return Decision{Step: Adopt, Target: all}
	}
	if !snap.matches(status.Admitted) || status.Admitted[0].Slot != 0 {
		return hold("MemberChanged")
	}
	if confirmedLoss && canStop(status) {
		return Decision{Step: StopRepair, Reason: reason}
	}
	if status.Pending != nil {
		return progress(status, &obs, cfg, now)
	}
	if status.DrainID != "" && status.RouteID == "" {
		if reason != "" {
			return hold(reason)
		}
		return hold("RouteRevoked")
	}
	if status.DrainID != "" || status.RouteID == "" {
		return hold("IncompleteCheckpoint")
	}
	if status.Excluded != nil {
		return reduced(status, snap)
	}
	_, fault, reason := split(snap, status.Admitted)
	if reason != "" {
		return hold(reason)
	}
	if fault == nil {
		if !snap.matches(status.Admitted, Serving) {
			return hold("NoTerminalProof")
		}
		return Decision{Step: Ready, Reason: "AllMembersServing"}
	}
	if original == snap && !confirmed(status, &obs, cfg, fault) {
		return confirming(fault)
	}
	// Confirmed faults close their gates even if another replica is growing.
	if status.Reservation == nil {
		return Decision{Step: Drain}
	}
	return disruption(status, nil)
}

// A late pause cannot reopen a closed route. An issued resize can still
// change membership and keeps its permit until its outcome is known.
func canStop(status *api.GroupStatus) bool {
	a := status.Pending
	return status.RouteID == "" && status.DrainID != "" && a != nil && a.ID != "" &&
		(a.Kind == Pause || !a.Issued && (a.Kind == ScaleDown || a.Kind == ScaleUp || a.Kind == Verify))
}

func canWithdraw(status *api.GroupStatus) bool {
	action := status.Pending
	return status.RouteID != "" && status.DrainID == "" &&
		(action == nil || !action.Issued && action.ID != "" && (action.Kind == Drain || action.Kind == Replace))
}

// The current membership cannot shrink past a lost leader or a second loss.
func terminalLoss(status *api.GroupStatus, snap *Snapshot) string {
	if snap == nil || len(snap.Samples) != snap.Expected || len(status.Admitted) == 0 || status.Admitted[0].Slot != 0 {
		return ""
	}
	lost := status.Excluded != nil
	for i, member := range status.Admitted {
		if member.Slot < 0 || int(member.Slot) >= snap.Expected || i > 0 && status.Admitted[i-1].Slot >= member.Slot {
			return ""
		}
		sample := &snap.Samples[member.Slot]
		if sample.State != Terminal || !sample.LayoutVerified || sample.Member != member ||
			member.Pod.UID == "" || member.ContainerID == "" || member.Instance == "" {
			continue
		}
		if member.Slot == 0 {
			return "LeaderLost"
		}
		if lost {
			return "MultipleFailures"
		}
		lost = true
	}
	return ""
}

func confirmed(status *api.GroupStatus, obs *Observation, cfg *Config, fault *api.Member) bool {
	previous := status.Confirming
	return previous != nil && previous.Member == *fault && !obs.Since.Truncate(time.Microsecond).After(previous.Since.Time) &&
		!obs.Started.Before(previous.Since.Add(cfg.ConfirmWindow))
}

func confirming(fault *api.Member) Decision {
	return Decision{Step: Confirm, Target: []api.Member{*fault}, Reason: "ConfirmingTerminalMember"}
}

//nolint:gocritic // Return the survivors, the terminal member and any policy veto.
func split(snap *Snapshot, admitted []api.Member) ([]api.Member, *api.Member, string) {
	if len(admitted) != len(snap.Samples) || !snap.matches(admitted, Serving, Waiting, Paused, Diagnosing, Terminal) {
		return nil, nil, "IncompleteRoster"
	}
	survivors := make([]api.Member, 0, len(admitted))
	var fault *api.Member
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		if sample.State != Terminal {
			survivors = append(survivors, sample.Member)
			continue
		}
		if i == 0 {
			return nil, nil, "LeaderLost"
		}
		if fault != nil {
			return nil, nil, "MultipleFailures"
		}
		fault = &sample.Member
	}
	return survivors, fault, ""
}

func disruption(status *api.GroupStatus, target []api.Member) Decision {
	if status.Reservation == nil || status.Reservation.LeaseUID == "" {
		return Decision{Step: Reserve, Reason: "RequestRepairSlot"}
	}
	if status.Reservation.Releasing || status.Reservation.ID == "" {
		return hold("InvalidReservation")
	}
	return Decision{Step: Drain, Target: target}
}

func reduced(status *api.GroupStatus, snap *Snapshot) Decision {
	lost := status.Excluded
	if lost.Slot < 1 || int(lost.Slot) >= len(snap.Samples) || len(status.Admitted)+1 != len(snap.Samples) ||
		!snap.matches(status.Admitted, Serving) ||
		slices.ContainsFunc(status.Admitted, func(m api.Member) bool { return m.Slot == lost.Slot }) {
		return hold("SurvivorsChanged")
	}
	sample := &snap.Samples[lost.Slot]
	if sample.Member == *lost && sample.State == Terminal {
		return Decision{Step: Replace}
	}
	if sample.State == Missing || replacing(status, sample) {
		return Decision{Step: Wait, Reason: "ReplacingWorker"}
	}
	if sample.Member.Pod.UID == lost.Pod.UID || sample.Member.ContainerID == lost.ContainerID ||
		sample.State != Standby || sample.Member.Instance != "" {
		return hold("StandbyUnproven")
	}
	return disruption(status, []api.Member{sample.Member})
}

func progress(status *api.GroupStatus, obs *Observation, cfg *Config, now time.Time) Decision {
	action := status.Pending
	joining := 0
	if action.Kind == ScaleUp || action.Kind == Drain && status.Excluded != nil {
		joining = 1
	}
	if action.ID == "" || action.ID == status.LastCommandID || action.StartedAt.IsZero() ||
		!action.Deadline.After(action.StartedAt.Time) || len(action.Joining) != joining {
		return hold("InvalidCheckpoint")
	}
	if obs.Started.Before(action.StartedAt.Time) {
		return Decision{Step: Wait, Reason: "AwaitingFreshSample"}
	}
	if action.Kind == Pause || action.Kind == ScaleDown && !action.Issued {
		if d := diagnosis(status, obs.Snapshot, now); d.Step != "" {
			return d
		}
	}
	if d := admission(status); d.Step != "" {
		return d
	}
	if !now.Before(action.Deadline.Time) && renewable(action) {
		return Decision{Step: Renew, Reason: "RecheckingProof"}
	}
	if action.Kind == Pause || action.Kind == ScaleDown || action.Kind == ScaleUp {
		if status.DrainID == "" || status.RouteID != "" {
			return hold("DrainUnproven")
		}
		return command(status, obs.Snapshot, now)
	}
	if !now.Before(action.Deadline.Time) && action.Kind != Replace {
		return hold("ActionTimedOut")
	}
	switch action.Kind {
	case Drain:
		if status.Excluded != nil {
			next := reduced(status, obs.Snapshot)
			if next.Step != Drain && next.Step != Wait {
				return hold("StandbyChanged")
			}
		} else if _, lost, reason := split(obs.Snapshot, status.Admitted); reason != "" ||
			lost == nil || status.Confirming == nil || *lost != status.Confirming.Member {
			return hold("FaultChanged")
		}
	case Verify, Resume:
		if status.DrainID == "" || status.RouteID != "" {
			return hold("InvalidVerification")
		}
		if !obs.Snapshot.matches(status.Admitted, Serving) {
			return verifyFault(status, obs, cfg)
		}
		if status.Excluded != nil {
			next := reduced(status, obs.Snapshot)
			if next.Step != Replace && next.Step != Wait && next.Step != Reserve && next.Step != Drain {
				return hold("ExclusionChanged")
			}
		} else if len(status.Admitted) != len(obs.Snapshot.Samples) {
			return hold("IncompleteRoster")
		}
	case Replace:
		if status.RouteID == "" || status.Excluded == nil || status.Reservation != nil {
			return hold("ReplacementMismatch")
		}
		switch next := reduced(status, obs.Snapshot); next.Step {
		case Reserve:
			return Decision{Step: Commit}
		case Wait:
			if !now.Before(action.Deadline.Time) {
				return hold("ReplacementTimedOut")
			}
			return next
		case Replace:
			if !now.Before(action.Deadline.Time) {
				return hold("ReplacementTimedOut")
			}
		default:
			return next
		}
	default:
		return hold("InvalidCheckpoint")
	}
	return Decision{Step: Execute}
}

func admission(status *api.GroupStatus) Decision {
	a, req := status.Pending, status.Reservation
	switch a.Kind {
	case Drain:
		if status.Excluded == nil && req == nil {
			return Decision{}
		}
	case Pause:
		if !a.Issued && status.RouteID == "" && status.DrainID != "" && status.Confirming != nil &&
			(req == nil || req.ID != "" && !req.Releasing && req.LeaseUID == "") {
			return Decision{Step: Reserve, Reason: "RequestRepairSlot"}
		}
	case ScaleDown, ScaleUp:
	default:
		return Decision{}
	}
	if req == nil || req.LeaseUID == "" || req.ID == "" || req.Releasing {
		return hold("MissingReservation")
	}
	return Decision{}
}

// Survivors derives the shrink recipients from the pinned membership and
// the exact failed instance. The admitted roster changes only at commit.
func Survivors(status *api.GroupStatus) []api.Member {
	if status.Confirming == nil || status.Excluded != nil {
		return nil
	}
	lost := status.Confirming.Member
	i := int(lost.Slot)
	if i <= 0 || i >= len(status.Admitted) || status.Admitted[i] != lost {
		return nil
	}
	return slices.Concat(status.Admitted[:i], status.Admitted[i+1:])
}

// UnavailableMember identifies the only slot that may be proven absent.
func UnavailableMember(status *api.GroupStatus) *api.Member {
	if status.Excluded != nil {
		return status.Excluded
	}
	if status.Confirming == nil {
		return nil
	}
	if a := status.Pending; a != nil && a.ID != "" && !a.Issued && (a.Kind == Drain || a.Kind == Pause) {
		return &status.Confirming.Member
	}
	if status.Reservation == nil || status.Reservation.ID == "" || status.Reservation.Releasing {
		return nil
	}
	if status.Pending == nil {
		return &status.Confirming.Member
	}
	if status.Reservation.LeaseUID == "" {
		return nil
	}
	switch status.Pending.Kind {
	case Drain, Pause, ScaleDown:
		return &status.Confirming.Member
	default:
		return nil
	}
}

// A persisted drain binds the original terminal member. A replacement held
// in standby cannot participate in the shrink or inherit that identity.
func effective(status *api.GroupStatus, snap *Snapshot) *Snapshot {
	member := UnavailableMember(status)
	if snap == nil || member == nil || status.Excluded != nil {
		return snap
	}
	old := *member
	if old.Slot < 1 || int(old.Slot) >= len(snap.Samples) {
		return snap
	}
	current := snap.Samples[old.Slot]
	if current.Member.Slot != old.Slot || current.State != Missing &&
		(current.State != Standby || current.Member.Instance != "" || current.Member.Pod.UID == "" ||
			current.Member.Pod.UID == old.Pod.UID || current.Member.ContainerID == "" ||
			current.Member.ContainerID == old.ContainerID || current.CommandID != "" ||
			current.CommandState != "" || !current.LayoutVerified) {
		return snap
	}
	view := *snap
	view.Samples = slices.Clone(snap.Samples)
	view.Samples[old.Slot] = Sample{Member: old, State: Terminal, LayoutVerified: true}
	return &view
}

// A second loss after growth can reuse the held repair slot. A provisional
// route must first be withdrawn and all gates proved closed again.
func verifyFault(status *api.GroupStatus, obs *Observation, cfg *Config) Decision {
	req := status.Reservation
	if status.Pending.Kind != Verify || status.Excluded != nil || status.LastCommandID == "" ||
		req == nil || req.LeaseUID == "" || req.Releasing || status.Pending.Issued {
		return hold("VerificationBlocked")
	}
	peers, lost, reason := split(obs.Snapshot, status.Admitted)
	if reason != "" || lost == nil {
		return hold("VerificationBlocked")
	}
	if !confirmed(status, obs, cfg, lost) {
		return confirming(lost)
	}
	return Decision{Step: Pause, Target: peers}
}
