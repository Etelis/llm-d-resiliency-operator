// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

// RosterDigest identifies the ordered, exact processes, including each launch.
func RosterDigest(members []api.Member) string {
	data, err := json.Marshal(members)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func targetDigest(st *api.ReplicaStatus) string {
	a := st.Pending
	switch a.Kind {
	case Pause:
		return st.RosterDigest
	case ScaleDown:
		return RosterDigest(Survivors(st))
	case Bootstrap, ScaleUp:
		members := slices.Clone(st.Admitted)
		for _, joining := range a.Joining {
			joining.Instance = a.ID
			if joining.Slot < 0 || int(joining.Slot) > len(members) {
				return ""
			}
			members = slices.Insert(members, int(joining.Slot), joining)
		}
		return RosterDigest(members)
	}
	return ""
}

func pristine(snap *Snapshot, members []api.Member) bool {
	digest := RosterDigest(members)
	for i := range snap.Samples {
		s := &snap.Samples[i]
		if !s.Pristine || s.PauseID != "" || s.MembershipEpoch != members[0].Instance ||
			s.Member.Instance != members[0].Instance || s.RosterDigest != digest {
			return false
		}
	}
	return true
}

// MembershipMatches checks committed evidence outside a changing roster.
func MembershipMatches(st *api.ReplicaStatus, snap *Snapshot) bool {
	if st.MembershipEpoch == "" || st.RosterDigest != RosterDigest(st.Admitted) {
		return false
	}
	for _, m := range st.Admitted {
		if m.Slot < 0 || int(m.Slot) >= len(snap.Samples) {
			return false
		}
		s := &snap.Samples[m.Slot]
		if s.State != Terminal && (s.MembershipEpoch != st.MembershipEpoch || s.RosterDigest != st.RosterDigest) {
			return false
		}
	}
	return true
}

const incidentAttempts = 8

// A successful return to service ends this disruption. Replacing an
// excluded worker and interrupting reduced service are separate incidents.
func beginIncident(st *api.ReplicaStatus, cfg *Config, now time.Time) {
	if st.IncidentDeadline == nil {
		deadline := metav1.NewMicroTime(now.Add(cfg.GrowthTimeout + cfg.ActionTimeout))
		st.IncidentDeadline, st.AttemptsRemaining = &deadline, incidentAttempts
	}
}

func bind(st *api.ReplicaStatus) {
	a := st.Pending
	if a == nil || a.Kind == Withdraw || st.IncidentDeadline == nil {
		return
	}
	if a.Deadline.After(st.IncidentDeadline.Time) && st.IncidentDeadline.After(a.StartedAt.Time) {
		a.Deadline = *st.IncidentDeadline
	}
	if a.ExpectedEpoch == "" && !a.Issued {
		a.ExpectedEpoch = st.MembershipEpoch
		a.TargetDigest = targetDigest(st)
	}
}

// DispatchBound checks a precharged command before the transport sends it.
func DispatchBound(st *api.ReplicaStatus, now time.Time) bool {
	a := st.Pending
	if a == nil || st.IncidentDeadline == nil || a.Deadline.After(st.IncidentDeadline.Time) ||
		st.AttemptsRemaining < 0 || st.AttemptsRemaining >= incidentAttempts || !now.Before(a.Deadline.Time) ||
		a.TargetDigest == "" || a.TargetDigest != targetDigest(st) || PhaseOf(st) == Invalid {
		return false
	}
	return a.Kind == Bootstrap || a.ExpectedEpoch != "" && a.ExpectedEpoch == st.MembershipEpoch &&
		st.RosterDigest == RosterDigest(st.Admitted)
}

func exhausted(st *api.ReplicaStatus, now time.Time) bool {
	return st.IncidentDeadline != nil && (st.AttemptsRemaining <= 0 || !now.Before(st.IncidentDeadline.Time))
}

func retryAbsent(a *api.Action, now time.Time, missing []int32) Decision {
	if len(missing) > 0 && now.Before(a.Deadline.Time) {
		return Decision{Step: Replay, Participants: missing}
	}
	return waiting(a, now)
}
