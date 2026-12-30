// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func (job *work) unverified() {
	job.serving = false
	job.verified = time.Time{}
	job.State.VerifiedAt = nil
	condition(&job.Replica, "Available", metav1.ConditionUnknown, "ServiceUnverified")
	condition(&job.Replica, "FullCapacity", metav1.ConditionUnknown, "ServiceUnverified")
}

// A new manager never inherits cached health from the status subresource.
func (job *work) publishHealth(now time.Time) {
	if !job.active || !meta.IsStatusConditionTrue(job.State.Conditions, "Available") {
		job.State.VerifiedAt = nil
		return
	}
	if job.verified.IsZero() || now.Before(job.verified) || !now.Before(job.verified.Add(job.ttl)) {
		job.unverified()
		return
	}
	// Report a conservative timestamp without writing on every observation.
	if prior := job.State.VerifiedAt; prior == nil || prior.After(now) || !now.Before(prior.Add(job.ttl/2)) {
		stamp := metav1.NewMicroTime(job.verified.Local().Truncate(time.Microsecond))
		job.State.VerifiedAt = &stamp
	}
}

func complete(target *r.Target, snap *r.Snapshot, st *api.ReplicaStatus) bool {
	if snap == nil || snap.Expected != int(st.Size) || len(snap.Samples) != snap.Expected ||
		len(target.Endpoints) != snap.Expected || !boundedSnapshot(snap, st.Size) || st.Size < 1 {
		return false
	}
	for i, sample := range snap.Samples {
		ep := &target.Endpoints[i]
		if int(sample.Member.Slot) != i || !r.SameMember(&sample.Member, &ep.Member) {
			return false
		}
		if i == 0 && (sample.Member.Pod.UID != st.LeaderPodUID || sample.Member.Pod.Name != st.LeaderPodName) {
			return false
		}
	}
	return true
}

func validView(group *r.Replica, view *r.Topology) bool {
	return view.Stable && !view.Policy.Unsettled && eligible(group, view)
}

// eligible also covers a workload that is scaling or rolling out.
func eligible(group *r.Replica, view *r.Topology) bool {
	if !view.Isolated || !view.Target.Recover || view.Mode != api.Recover ||
		view.Target.Model == "" || !bounded(view.Target.Model, 512) || view.Owner.UID != group.Spec.Set.UID ||
		group.Spec.Set.UID == "" || !slices.Contains(group.Finalizers, api.Finalizer) || group.DeletionTimestamp != nil {
		return false
	}
	for i := range view.Target.Endpoints {
		ep := &view.Target.Endpoints[i]
		if ep.Absent && ep.Member.Pod.UID == "" {
			continue
		}
		if !ep.PortsSet || ep.ResourceVersion == "" {
			return false
		}
	}
	return true
}

func sameRoster(st *api.ReplicaStatus, plan *r.Decision) bool {
	return slices.Equal(st.Admitted, plan.Admitted) && (st.Excluded == nil && plan.Excluded == nil ||
		st.Excluded != nil && plan.Excluded != nil && *st.Excluded == *plan.Excluded)
}

// Only the engine can certify a successful native operation. Independently
// bind every serving member to a live Pod and the previous admitted identity.
func validRoster(in *r.Input, plan *r.Decision) bool {
	st := in.State
	count := len(plan.Admitted)
	if plan.Excluded != nil {
		count++
	}
	if count != int(st.Size) || len(plan.Admitted) == 0 {
		return false
	}
	previous := int32(-1)
	serving := false
	for _, m := range plan.Admitted {
		if m.Slot <= previous || m.Slot >= st.Size || m.Pod.UID == "" || m.Pod.Name == "" || m.ContainerID == "" ||
			m.Port < 0 || m.Port > 65535 {
			return false
		}
		ep := &in.Target.Endpoints[m.Slot]
		if ep.Absent || ep.Terminal || ep.IP == "" || !r.SameMember(&ep.Member, &m) ||
			in.Snapshot.Samples[m.Slot].State != r.Serving {
			return false
		}
		if slices.ContainsFunc(st.Admitted, func(old api.Member) bool {
			// Preserve the recorded offer until its withdrawal is proven.
			return old.Slot == m.Slot && old != m
		}) && !samePodRejoin(in, plan, &m) {
			return false
		}
		if plan.Excluded != nil && plan.Excluded.Slot == m.Slot {
			return false
		}
		previous = m.Slot
		serving = serving || m.Port > 0
	}
	return serving && validExclusion(in, plan.Excluded)
}

// A native rejoin may refresh one running, headless worker in place. The
// published cohort must already match, so this never authorizes a route write.
// The caller still requires full engine verification and live reinspection.
func samePodRejoin(in *r.Input, plan *r.Decision, m *api.Member) bool {
	st := in.State
	if plan.Kind != r.Ready || !in.Confirmed || st.Pending != nil || st.GrowthClaim != "" ||
		st.Excluded != nil || plan.Excluded != nil || len(st.Admitted) != len(plan.Admitted) ||
		m.Slot <= 0 || int(m.Slot) >= len(st.Admitted) || m.Port != 0 {
		return false
	}
	old, ep := &st.Admitted[m.Slot], &in.Target.Endpoints[m.Slot]
	if !restarted(old, m) || old.Port != 0 || old.Address == "" || old.Address != m.Address || ep.IP != m.Address ||
		!ep.PortsSet || ep.Ports != "" {
		return false
	}
	for i := range st.Admitted {
		if i != int(m.Slot) && st.Admitted[i] != plan.Admitted[i] {
			return false
		}
	}
	return r.Published(in.Target, plan.Admitted)
}

func validExclusion(in *r.Input, lost *api.Member) bool {
	if lost == nil {
		return true
	}
	if lost.Slot < 1 || lost.Slot >= in.State.Size {
		return false
	}
	if old := in.State.Excluded; old != nil {
		return *old == *lost
	}
	if !slices.Contains(in.State.Admitted, *lost) {
		return false
	}
	pending := in.State.Pending
	if pending != nil && pending.Kind == r.Command && pending.Removing == lost.Slot && pending.Issued {
		ep := &in.Target.Endpoints[lost.Slot]
		return r.SameMember(lost, &ep.Member) || ep.Absent && ep.Member.Pod.UID == "" ||
			ep.PortsSet && ep.Ports == ""
	}
	// A restarted container proves only its predecessor exited. Plan and Verify
	// must still attest native exclusion before a later rejoin can be considered.
	return confirmedLoss(in, lost.Slot) || in.Confirmed && restarted(lost, &in.Target.Endpoints[lost.Slot].Member)
}

func (rec *Reconciler) verify(ctx context.Context, in *r.Input, plan *r.Decision) bool {
	return validRoster(in, plan) && rec.Engines[in.Target.Engine].Verify(ctx, *in, plan.Admitted) == nil && ctx.Err() == nil
}
