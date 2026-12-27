// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"cmp"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	Hold       = "Hold"
	Wait       = "Wait"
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
	Replay     = "Replay"
)

type Decision struct {
	RecheckAt    time.Time
	Step         string
	Reason       string
	Removing     int32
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

func replacing(lost *api.Member, sample *Sample) bool {
	member := sample.Member
	return lost != nil &&
		member.Slot == lost.Slot && member.Pod.Name == lost.Pod.Name && member.Pod.UID != "" && member.Pod.UID != lost.Pod.UID &&
		member.ContainerID != lost.ContainerID && member.Instance == "" &&
		sample.State == Unknown && !sample.LayoutVerified &&
		sample.CommandID == "" && sample.CommandState == ""
}

func (snap *Snapshot) valid(status *api.ReplicaStatus) bool {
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
		if sample.State == Missing && status.Excluded != nil && status.Excluded.Slot == m.Slot || replacing(status.Excluded, sample) {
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

func foreign(status *api.ReplicaStatus, snap *Snapshot) bool {
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		// The removed instance never received the shrink. Its final completed
		// request can be from the previous round.
		if status.Excluded != nil && sample.Member == *status.Excluded && sample.State == Terminal &&
			sample.CommandState == Succeeded && sample.CommandID != "" {
			continue
		}
		if sample.ActiveID != "" && (status.Pending == nil || !status.Pending.Issued || sample.ActiveID != status.Pending.ID) {
			return true
		}
		if status.Pending != nil && status.Pending.Issued && sample.CommandID == status.Pending.ID &&
			(status.Pending.Kind == ScaleDown || status.Pending.Kind == ScaleUp) {
			continue
		}
		if sample.PauseID != "" && (status.Pending == nil ||
			status.Pending.Kind != ScaleDown && (status.Pending.Kind != Pause || !status.Pending.Issued ||
				sample.PauseID != status.Pending.ID || !slices.Contains(status.Pending.Participants, sample.Member.Slot))) {
			return true
		}
		if sample.CommandID != "" && sample.CommandID != status.LastCommandID || sample.CommandState == Running ||
			sample.CommandState == Failed || sample.CommandState != "" && sample.CommandID == "" {
			return true
		}
	}
	return false
}

// ServingMembers excludes conflicting operations even when every member reports healthy.
func ServingMembers(status *api.ReplicaStatus, snap *Snapshot) bool {
	return ServingRoute(status) && snap.valid(status) && MembershipMatches(status, snap) && !foreign(status, snap) &&
		snap.matches(status.Admitted, Serving)
}

// Decide uses only the checkpoint, a matched observation and an explicit time.
// It never infers a successful resize from healthy peers alone.
func Decide(status *api.ReplicaStatus, obs Observation, cfg *Config, now time.Time) Decision {
	phase := PhaseOf(status)
	switch phase {
	case Invalid:
		return hold("InvalidCheckpoint")
	case Withdraw:
		return Decision{Step: Execute}
	}
	if cfg == nil {
		return hold("InvalidConfiguration")
	}
	if obs.Since.IsZero() || obs.Started.Before(obs.Since) || obs.Started.After(now) {
		return hold("InvalidObservationTime")
	}
	snap := effective(status, obs.Snapshot)
	obs.Snapshot = snap
	reason := terminalLoss(status, snap)
	confirmedLoss := reason != "" && confirmed(&obs, cfg)
	// An unrelated peer may be unreachable. Repairs still need the full roster.
	changed := departed(status, snap)
	if (confirmedLoss || changed) && CanWithdraw(status) {
		return Decision{Step: Withdraw}
	}
	if phase == Revoked {
		if changed && reason == "" {
			reason = "MemberChanged"
		}
		return hold(cmp.Or(reason, "RouteRevoked"))
	}
	if unusedGrowth(status, &obs) {
		return Decision{Step: StopRepair, Reason: "StandbyChanged"}
	}
	if !snap.valid(status) {
		return hold("UnprovenMembership")
	}
	if foreign(status, snap) {
		return hold("ForeignCommand")
	}
	switch phase {
	case Bootstrap:
		return bootProgress(status, &obs, now)
	case Unbound:
		all := slots(snap.Samples)
		if bootstrapAllowed(snap) {
			return Decision{Step: Bootstrap, Target: all}
		}
		if !snap.matches(all, Serving) || !pristine(snap, all) {
			return hold("ReconstructionRequired")
		}
		return Decision{Step: Adopt, Target: all}
	}
	if !snap.matches(status.Admitted) {
		return hold("MemberChanged")
	}
	if a := status.Pending; a == nil || !a.Issued || a.Kind != ScaleUp && a.Kind != ScaleDown {
		if !MembershipMatches(status, snap) {
			return hold("UnprovenMembership")
		}
	}
	if confirmedLoss && phase == Pause && status.Pending.Issued {
		return hold(reason)
	}
	if confirmedLoss && canStop(status) {
		return Decision{Step: StopRepair, Reason: reason}
	}
	switch phase {
	case ServingReduced, Reserving:
		return reduced(status, snap)
	case ServingFull:
		return full(status, &obs, cfg)
	default:
		return progress(status, &obs, cfg, now)
	}
}

func full(status *api.ReplicaStatus, obs *Observation, cfg *Config) Decision {
	snap := obs.Snapshot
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
	if !confirmed(obs, cfg) {
		return awaitingConfirmation(obs, cfg)
	}
	// A failed group is already unavailable. Never delay shrink behind a planned growth.
	return Decision{Step: Drain, Removing: fault.Slot}
}

// Issued commands stay charged until their outcome is known.
func canStop(status *api.ReplicaStatus) bool {
	switch PhaseOf(status) {
	case Pause, ScaleDown, ScaleUp, Verify:
		return !status.Pending.Issued
	default:
		return false
	}
}

// An issued drain can have a delayed gate patch even while every Pod
// still advertises the old route. Finish that drain before releasing it.
func unusedGrowth(status *api.ReplicaStatus, obs *Observation) bool {
	a := status.Pending
	snap := obs.Snapshot
	return a != nil && a.Kind == Drain && !a.Issued && status.Excluded != nil && PhaseOf(status) == Drain &&
		obs.Published && snap != nil && snap.Expected == len(snap.Samples) &&
		snap.matches(status.Admitted, Serving) && !snap.matches(a.Joining, Standby)
}

func CanWithdraw(status *api.ReplicaStatus) bool {
	switch PhaseOf(status) {
	case ServingFull, ServingReduced, Reserving, Drain, Replace:
		return true
	default:
		return false
	}
}

// The live Pod lookup can disprove an old route. It cannot authorize a
// resize. A worker already selected for removal may leave during its drain.
func departed(status *api.ReplicaStatus, snap *Snapshot) bool {
	if snap == nil || len(snap.Samples) != snap.Expected {
		return false
	}
	lost := UnavailableMember(status)
	for i := range status.Admitted {
		m := &status.Admitted[i]
		if m == lost || m.Slot < 0 || int(m.Slot) >= snap.Expected || m.Pod.UID == "" {
			continue
		}
		s := &snap.Samples[m.Slot]
		current := &s.Member
		if current.Slot != m.Slot {
			continue
		}
		if s.State == Missing || current.Pod.Name == m.Pod.Name && current.Pod.UID != "" &&
			(current.Pod.UID != m.Pod.UID || current.ContainerID != "" && current.ContainerID != m.ContainerID) {
			return true
		}
	}
	return false
}

// The current membership cannot shrink past a lost leader or a second loss.
func terminalLoss(status *api.ReplicaStatus, snap *Snapshot) string {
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

func awaitingConfirmation(obs *Observation, cfg *Config) Decision {
	return Decision{Step: Wait, Reason: "ConfirmingTerminalMember", RecheckAt: obs.Since.Add(cfg.ConfirmWindow)}
}

func confirmed(obs *Observation, cfg *Config) bool {
	return cfg.ConfirmWindow > 0 && !obs.Started.Before(obs.Since.Add(cfg.ConfirmWindow))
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

func reduced(status *api.ReplicaStatus, snap *Snapshot) Decision {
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
	if sample.State == Missing || replacing(status.Excluded, sample) {
		return Decision{Step: Wait, Reason: "ReplacingWorker"}
	}
	if sample.Member.Pod.UID == lost.Pod.UID || sample.Member.ContainerID == lost.ContainerID ||
		sample.State != Standby || sample.Member.Instance != "" {
		return hold("StandbyUnproven")
	}
	switch status.GrowthClaim {
	case "":
		return Decision{Step: Reserve}
	case api.GrowthPending, api.GrowthAdmitted:
		return Decision{Step: Drain, Target: []api.Member{sample.Member}}
	default:
		return hold("InvalidGrowthClaim")
	}
}

func progress(status *api.ReplicaStatus, obs *Observation, cfg *Config, now time.Time) Decision {
	action := status.Pending
	if obs.Started.Before(action.StartedAt.Time) {
		return Decision{Step: Wait, Reason: "AwaitingFreshSample"}
	}
	if action.Kind == Pause || action.Kind == ScaleDown && !action.Issued {
		if d := diagnosis(status, obs.Snapshot, now); d.Step != "" {
			return d
		}
	}
	if !now.Before(action.Deadline.Time) && renewable(action) && status.IncidentDeadline != nil && !exhausted(status, now) {
		return Decision{Step: Renew, Reason: "RecheckingProof"}
	}
	if action.Kind == Pause || action.Kind == ScaleDown || action.Kind == ScaleUp {
		if action.ExpectedEpoch != status.MembershipEpoch || action.TargetDigest == "" || action.TargetDigest != targetDigest(status) {
			return hold("CommandBindingChanged")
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
			lost == nil || lost.Slot != action.Removing {
			return hold("FaultChanged")
		}
	case Verify, Resume:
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

// Survivors derives the shrink recipients from the pinned membership and
// the exact failed instance. The admitted roster changes only at commit.
func Survivors(status *api.ReplicaStatus) []api.Member {
	lost := UnavailableMember(status)
	if lost == nil || status.Excluded != nil {
		return nil
	}
	i := int(lost.Slot)
	return slices.Concat(status.Admitted[:i], status.Admitted[i+1:])
}

// UnavailableMember identifies the only slot that may be proven absent.
func UnavailableMember(status *api.ReplicaStatus) *api.Member {
	if status.Excluded != nil {
		return status.Excluded
	}
	a := status.Pending
	if a == nil || a.ID == "" || (a.Kind != Drain && a.Kind != Pause && a.Kind != ScaleDown) ||
		a.Removing < 1 || int(a.Removing) >= len(status.Admitted) || status.Admitted[a.Removing].Slot != a.Removing {
		return nil
	}
	return &status.Admitted[a.Removing]
}

// A persisted drain binds the original terminal member. An unstarted
// replacement cannot join the shrink. Its gate still has to prove closure.
func effective(status *api.ReplicaStatus, snap *Snapshot) *Snapshot {
	member := UnavailableMember(status)
	if snap == nil || member == nil || status.Excluded != nil {
		return snap
	}
	old := *member
	if old.Slot < 1 || int(old.Slot) >= len(snap.Samples) {
		return snap
	}
	current := &snap.Samples[old.Slot]
	m := current.Member
	standby := current.State == Standby && current.LayoutVerified && m.Instance == "" &&
		m.Pod.Name == old.Pod.Name && m.Pod.UID != "" && m.Pod.UID != old.Pod.UID &&
		m.ContainerID != "" && m.ContainerID != old.ContainerID &&
		current.CommandID == "" && current.CommandState == ""
	if m.Slot != old.Slot || current.State != Missing && !standby && !replacing(member, current) {
		return snap
	}
	view := *snap
	view.Samples = slices.Clone(snap.Samples)
	view.Samples[old.Slot] = Sample{Member: old, State: Terminal, LayoutVerified: true}
	return &view
}

// After growth, keep the claim until the group can serve again. A provisional
// route must first be withdrawn and all gates proved closed again.
func verifyFault(status *api.ReplicaStatus, obs *Observation, cfg *Config) Decision {
	if status.Pending.Kind != Verify || status.Excluded != nil || status.LastCommandID == "" ||
		status.GrowthClaim != api.GrowthAdmitted || status.Pending.Issued {
		return hold("VerificationBlocked")
	}
	peers, lost, reason := split(obs.Snapshot, status.Admitted)
	if reason != "" || lost == nil {
		return hold("VerificationBlocked")
	}
	if !confirmed(obs, cfg) {
		return awaitingConfirmation(obs, cfg)
	}
	return Decision{Step: Pause, Target: peers, Removing: lost.Slot}
}
