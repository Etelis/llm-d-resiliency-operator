// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func (job *work) summarize(snap *r.Snapshot, managed bool) {
	status := &job.State
	status.Faulted, status.Unknown = nil, nil
	full := len(snap.Samples) == int(status.Size)
	verified := managed && len(status.Admitted) > 0 && r.ServingRoute(status)
	for i := range snap.Samples {
		sample := &snap.Samples[i]
		switch sample.State {
		case r.Terminal, r.Waiting, r.Paused, r.Diagnosing:
			status.Faulted = append(status.Faulted, sample.Member.Slot)
		case r.Serving:
		default:
			status.Unknown = append(status.Unknown, sample.Member.Slot)
		}
		if sample.State != r.Serving || sample.CommandState == r.Failed || sample.CommandState == r.Running {
			full = false
		}
	}
	for _, member := range status.Admitted {
		if member.Slot < 0 || int(member.Slot) >= len(snap.Samples) {
			verified = false
			continue
		}
		current := &snap.Samples[member.Slot]
		if current.State != r.Serving || current.Member != member || !current.LayoutVerified ||
			current.CommandState == r.Failed || current.CommandState == r.Running {
			verified = false
		}
	}
	health := "Unavailable"
	capacity := metav1.ConditionFalse
	switch {
	case full && (!managed || verified) && status.Excluded == nil:
		health = "Healthy"
		if managed && !job.sample.Unstable {
			capacity = metav1.ConditionTrue
		}
	case verified && status.Excluded != nil:
		health = "Degraded"
	case len(status.Unknown) > 0 && len(status.Faulted) == 0:
		health = r.Unknown
	case !managed || len(status.Faulted) > 0:
		health = "Unhealthy"
	}
	available := metav1.ConditionFalse
	if verified {
		available = metav1.ConditionTrue
	}
	if !managed {
		available, capacity = metav1.ConditionUnknown, metav1.ConditionUnknown
	}
	job.serving = verified
	condition(&job.Replica, "Available", available, health)
	condition(&job.Replica, "FullCapacity", capacity, health)
}

func condition(group *r.Replica, kind string, state metav1.ConditionStatus, reason string) {
	meta.SetStatusCondition(&group.State.Conditions, metav1.Condition{
		Type: kind, Status: state, Reason: reason, Message: reason, ObservedGeneration: group.Generation,
	})
}

func (job *work) clearObservation(reason string) {
	job.serving = false
	job.State.RouteProof = nil
	job.State.Faulted = nil
	job.State.Unknown = nil
	condition(&job.Replica, "Available", metav1.ConditionUnknown, reason)
	condition(&job.Replica, "FullCapacity", metav1.ConditionUnknown, reason)
}

func (job *work) report(blocked bool, reason string) {
	state := metav1.ConditionFalse
	if blocked {
		state = metav1.ConditionTrue
	}
	condition(&job.Replica, "Blocked", state, reason)
}

func aggregate(group *api.EngineGroup, inv *r.Inventory, jobs []work) api.GroupStatus {
	result := api.GroupStatus{Conditions: slices.Clone(group.Status.Conditions)}
	if inv != nil {
		result.Mode = inv.Mode
	}
	var full int64
	var unknown bool
	issue := ""
	for i := range jobs {
		job := &jobs[i]
		if job.remove {
			continue
		}
		result.Replicas = append(result.Replicas, *job.State.DeepCopy())
		if c := meta.FindStatusCondition(job.State.Conditions, "Blocked"); c != nil && c.Status == metav1.ConditionTrue && issue == "" {
			issue = c.Reason
		}
		if !job.active {
			continue
		}
		result.ObservedReplicas++
		unknown = unknown || meta.IsStatusConditionPresentAndEqual(job.State.Conditions, "Available", metav1.ConditionUnknown)
		if meta.IsStatusConditionTrue(job.State.Conditions, "Available") {
			result.AvailableReplicas++
		}
		if meta.IsStatusConditionTrue(job.State.Conditions, "FullCapacity") {
			full++
		}
	}
	available, capacity, blocked := metav1.ConditionFalse, metav1.ConditionFalse, metav1.ConditionFalse
	reason := "ReplicasProgressing"
	switch {
	case inv == nil:
		available, capacity, reason = metav1.ConditionUnknown, metav1.ConditionUnknown, "TopologyUnavailable"
	case inv.Desired == 0 && result.ObservedReplicas == 0:
		reason = "ScaledToZero"
	case inv.Mode == api.Observe:
		available, capacity, reason = metav1.ConditionUnknown, metav1.ConditionUnknown, "ObserveOnly"
	case unknown && result.AvailableReplicas == 0:
		available, capacity, reason = metav1.ConditionUnknown, metav1.ConditionUnknown, "ServiceUnverified"
	case result.AvailableReplicas > 0:
		available, reason = metav1.ConditionTrue, "ReducedCapacity"
		if inv.Unmanaged == 0 && !inv.Policy.Unsettled && full == inv.Desired && int64(result.ObservedReplicas) == inv.Desired {
			capacity, reason = metav1.ConditionTrue, "AllMembersServing"
		}
	}
	set := func(kind string, state metav1.ConditionStatus, why string) {
		meta.SetStatusCondition(&result.Conditions, metav1.Condition{
			Type: kind, Status: state, Reason: why, Message: why, ObservedGeneration: group.Generation,
		})
	}
	set("Available", available, reason)
	set("FullCapacity", capacity, reason)
	if inv != nil && inv.Unmanaged > 0 {
		issue = "CheckpointCapacityExceeded"
		meta.SetStatusCondition(&result.Conditions, metav1.Condition{
			Type: "EnrollmentLimited", Status: metav1.ConditionTrue, Reason: issue, ObservedGeneration: group.Generation,
			Message: fmt.Sprintf("%d replicas unmanaged due to checkpoint size or identity limits", inv.Unmanaged),
		})
	} else if meta.FindStatusCondition(result.Conditions, "EnrollmentLimited") != nil {
		set("EnrollmentLimited", metav1.ConditionFalse, "WithinCheckpointLimits")
	}
	if issue != "" {
		blocked, reason = metav1.ConditionTrue, issue
	}
	set("Blocked", blocked, reason)
	return result
}

// A single resourceVersion protects every new intent. Leave the shared
// object untouched on conflict or a lost API response.
func (rec *Reconciler) commit(ctx context.Context, group *api.EngineGroup, inv *r.Inventory, jobs []work) error {
	previous := make(map[types.UID]*api.ReplicaStatus, len(group.Status.Replicas))
	for i := range group.Status.Replicas {
		st := &group.Status.Replicas[i]
		previous[st.LeaderPodUID] = st
	}
	for i := range jobs {
		st := &jobs[i].State
		jobs[i].publishProof(time.Now())
		if old := previous[st.LeaderPodUID]; old != nil {
			for j := range st.Conditions {
				c := &st.Conditions[j]
				if prior := meta.FindStatusCondition(old.Conditions, c.Type); prior != nil && prior.Status == c.Status {
					c.LastTransitionTime = prior.LastTransitionTime
				}
			}
		}
	}
	status := aggregate(group, inv, jobs)
	if reflect.DeepEqual(group.Status, status) {
		return nil
	}
	next := group.DeepCopy()
	next.Status = status
	if err := rec.Client.Status().Update(ctx, next); err != nil {
		return err
	}
	*group = *next
	if rec.Recorder != nil {
		for i := range status.Replicas {
			st := &status.Replicas[i]
			before := previous[st.LeaderPodUID]
			if before == nil {
				before = &api.ReplicaStatus{}
			}
			rec.record(group, before, st)
		}
	}
	return nil
}

func (rec *Reconciler) record(group *api.EngineGroup, before, status *api.ReplicaStatus) {
	if owner := metav1.GetControllerOf(group); before.Retirement == nil && status.Retirement != nil &&
		owner != nil && owner.UID == group.Spec.LWS.UID {
		ref := &corev1.ObjectReference{
			APIVersion: owner.APIVersion, Kind: owner.Kind, Namespace: group.Namespace, Name: owner.Name, UID: owner.UID,
		}
		rec.Recorder.Eventf(ref, group, corev1.EventTypeWarning, "ReplicaRetiring", "Retire",
			"Retiring %s (UID %s) pending isolation of the original participants", status.LeaderPodName, status.LeaderPodUID)
	}
	prior := meta.FindStatusCondition(before.Conditions, "Blocked")
	if c := meta.FindStatusCondition(status.Conditions, "Blocked"); c != nil && c.Status == metav1.ConditionTrue &&
		(prior == nil || prior.Status != c.Status || prior.Reason != c.Reason) {
		rec.Recorder.Eventf(group, nil, corev1.EventTypeWarning, "RecoveryBlocked", "Reconcile",
			"Recovery held for %s: %s", status.LeaderPodName, c.Reason)
	}
	if !slices.Equal(status.Faulted, before.Faulted) && len(status.Faulted) > 0 {
		rec.Recorder.Eventf(group, nil, corev1.EventTypeWarning, "FaultObserved", "Reconcile",
			"Affected members of %s: %v", status.LeaderPodName, status.Faulted)
	}
	if status.RouteID != "" && status.RouteID != before.RouteID {
		rec.Recorder.Eventf(group, nil, corev1.EventTypeNormal, "ServiceVerified", "Resume",
			"%s serving on %d members", status.LeaderPodName, len(status.Admitted))
	}
}
