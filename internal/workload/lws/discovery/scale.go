// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"strings"

	autoscaling "k8s.io/api/autoscaling/v2"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const SingleDrainKey = "iro.llm-d.ai/allow-single-replica-drain"

const revisionKey = "disaggregatedset.x-k8s.io/revision"

func countIs(obj map[string]any, want int64, path ...string) bool {
	n, ok, err := unstructured.NestedInt64(obj, path...)
	return ok && err == nil && n == want
}

func roleIn(obj *unstructured.Unstructured, name string, path ...string) map[string]any {
	list, _, err := unstructured.NestedSlice(obj.Object, path...)
	if err != nil {
		return nil
	}
	for _, v := range list {
		if role, ok := v.(map[string]any); ok && role["name"] == name {
			return role
		}
	}
	return nil
}

func drainPolicy(set, owner *unstructured.Unstructured, role string) r.DrainPolicy {
	val, specified := owner.GetAnnotations()[SingleDrainKey]
	desired, _, err := unstructured.NestedInt64(set.Object, "spec", "replicas")
	policy := r.DrainPolicy{Desired: desired, AllowSingle: val == "true", Invalid: specified && val != "true" && val != "false"}
	policy.Unsettled = err != nil || desired < 1 || !countIs(set.Object, desired, "status", "updatedReplicas") ||
		!countIs(set.Object, desired, "status", "replicas") ||
		!countIs(set.Object, set.GetGeneration(), "status", "observedGeneration")
	if owner == set || policy.Unsettled {
		return policy
	}
	target, _, revErr := unstructured.NestedString(owner.Object, "status", "targetRevision")
	_, canary, canaryErr := unstructured.NestedMap(owner.Object, "status", "canary")
	spec := roleIn(owner, role, "spec", "roles")
	mode, _, modeErr := unstructured.NestedString(spec, "scaling", "mode")
	sub, _, subErr := unstructured.NestedSlice(spec, "subRoles")
	policy.External = mode == "External"
	status := roleIn(owner, role, "status", "roleStatuses")
	policy.Unsettled = revErr != nil || target == "" || target != set.GetLabels()[revisionKey] ||
		canaryErr != nil || canary || modeErr != nil || subErr != nil || len(sub) != 0 || spec == nil ||
		!countIs(owner.Object, owner.GetGeneration(), "status", "observedGeneration") ||
		!countIs(owner.Object, 0, "status", "updatingSlices") ||
		!countIs(status, desired, "desiredReplicas") || !countIs(status, desired, "replicas") ||
		!countIs(status, desired, "updatedReplicas")
	return policy
}

type DisruptionPolicy struct {
	Reader    client.Reader
	Namespace string
}

// Retains checks the autoscaler's floor before a voluntary interruption.
// A hash-indexed group has no stable survivor order across a scale-in.
func (src *DisruptionPolicy) Retains(ctx context.Context, group, peer *r.Replica, policy r.DrainPolicy) error {
	var list autoscaling.HorizontalPodAutoscalerList
	if err := src.Reader.List(ctx, &list, client.InNamespace(src.Namespace)); err != nil {
		return err
	}
	name := group.Spec.Set.Name + "-" + group.Spec.Role
	if policy.External {
		scaler := &unstructured.Unstructured{}
		scaler.SetGroupVersionKind(ParentGVK.GroupVersion().WithKind("DisaggregatedSetRoleScaler"))
		if err := src.Reader.Get(ctx, client.ObjectKey{Namespace: src.Namespace, Name: name}, scaler); err != nil {
			return err
		}
		if scaler.GetDeletionTimestamp() != nil || !owns(scaler, ParentGVK.Kind, ParentGVK.GroupVersion().String(), group.Spec.Set) ||
			!countIs(scaler.Object, policy.Desired, "spec", "replicas") {
			return ErrChanging
		}
	}
	external := false
	for i := range list.Items {
		h := &list.Items[i]
		ref := h.Spec.ScaleTargetRef
		switch {
		case ref.Kind == SetGVK.Kind && ref.Name == group.Spec.LWS.Name && strings.HasPrefix(ref.APIVersion, SetGVK.Group+"/"):
		case policy.External && ref.Kind == "DisaggregatedSetRoleScaler" && ref.Name == name &&
			strings.HasPrefix(ref.APIVersion, ParentGVK.Group+"/"):
			external = true
		default:
			continue
		}
		floor := int64(ptr.Deref(h.Spec.MinReplicas, 1))
		if h.DeletionTimestamp != nil || floor < 1 || floor > policy.Desired {
			return ErrChanging
		}
		for _, replica := range []*r.Replica{group, peer} {
			if replica == nil || floor == policy.Desired {
				continue
			}
			index := replica.State.GroupIndex
			if index.Type != intstr.Int || index.IntVal < 0 || int64(index.IntVal) >= floor {
				return ErrChanging
			}
		}
	}
	if policy.External && !external {
		return ErrChanging
	}
	return nil
}
