// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"reflect"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// A planned drain preserves verified service until the first close is authorized.
func servingRoute(status *api.GroupStatus) bool {
	a := status.Pending
	return status.RouteID != "" && (a == nil || a.Kind == r.Replace || a.Kind == r.Drain && status.Excluded != nil && !a.Issued)
}

func summarize(group *api.EngineGroup, snap *r.Snapshot, managed bool) {
	status := &group.Status
	status.Faulted, status.Unknown = nil, nil
	full := len(snap.Samples) == int(group.Spec.Size)
	verified := managed && len(status.Admitted) > 0 && servingRoute(status)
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
		if managed {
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
	condition(group, "Available", available, health)
	condition(group, "FullCapacity", capacity, health)
}

func condition(group *api.EngineGroup, kind string, state metav1.ConditionStatus, reason string) {
	meta.SetStatusCondition(&group.Status.Conditions, metav1.Condition{
		Type: kind, Status: state, Reason: reason, Message: reason, ObservedGeneration: group.Generation,
	})
}

func clearObservation(group *api.EngineGroup, reason string) {
	group.Status.Faulted = nil
	group.Status.Unknown = nil
	condition(group, "Available", metav1.ConditionUnknown, reason)
	condition(group, "FullCapacity", metav1.ConditionUnknown, reason)
}

func (rec *Reconciler) save(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus,
	blocked bool, reason string, delay time.Duration,
) (ctrl.Result, error) {
	status := &group.Status
	state := metav1.ConditionFalse
	if blocked {
		state = metav1.ConditionTrue
	}
	condition(group, "Blocked", state, reason)
	for i := range status.Conditions {
		current := &status.Conditions[i]
		prior := meta.FindStatusCondition(before.Conditions, current.Type)
		if prior != nil && prior.Status == current.Status {
			current.LastTransitionTime = prior.LastTransitionTime
		}
	}
	if reflect.DeepEqual(before, status) {
		return ctrl.Result{RequeueAfter: delay}, nil
	}
	if err := rec.Client.Status().Update(ctx, group); err != nil {
		return ctrl.Result{}, err
	}
	if rec.Recorder != nil {
		if prior := meta.FindStatusCondition(before.Conditions, "Blocked"); blocked &&
			(prior == nil || prior.Status != state || prior.Reason != reason) {
			rec.Recorder.Eventf(group, nil, corev1.EventTypeWarning, "RecoveryBlocked", "Reconcile", "Recovery held: %s", reason)
		}
		if !slices.Equal(status.Faulted, before.Faulted) && len(status.Faulted) > 0 {
			rec.Recorder.Eventf(group, nil, corev1.EventTypeWarning, "FaultObserved", "Reconcile", "Affected members: %v", status.Faulted)
		}
		if status.RouteID != "" && status.RouteID != before.RouteID {
			rec.Recorder.Eventf(group, nil, corev1.EventTypeNormal, "ServiceVerified", "Resume",
				"Serving on %d members", len(status.Admitted))
		}
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}
