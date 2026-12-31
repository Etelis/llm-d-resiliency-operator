// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"

	autoscaling "k8s.io/api/autoscaling/v2"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestScaleInProtectsBothOrdinals(t *testing.T) {
	t.Parallel()
	for _, external := range []bool{false, true} {
		src, parent, set := setup(t)
		ctx := t.Context()
		group := &api.LWSRecovery{Spec: api.GroupSpec{Set: d.Ref(parent), LWS: d.Ref(set), Role: "decode"}}
		primary, peer := &r.Replica{LWSRecovery: group}, &r.Replica{LWSRecovery: group}
		primary.State.GroupIndex, peer.State.GroupIndex = intstr.FromInt32(0), intstr.FromInt32(1)
		policy := r.DrainPolicy{Desired: 3, External: external}
		ref := autoscaling.CrossVersionObjectReference{APIVersion: d.SetVersion, Kind: d.SetGVK.Kind, Name: set.GetName()}
		scaler := &unstructured.Unstructured{}
		if external {
			ref = autoscaling.CrossVersionObjectReference{
				APIVersion: d.ParentGVK.GroupVersion().String(),
				Kind:       "DisaggregatedSetRoleScaler", Name: parent.GetName() + "-decode",
			}
			scaler.SetGroupVersionKind(d.ParentGVK.GroupVersion().WithKind(ref.Kind))
			scaler.SetNamespace(src.Namespace)
			scaler.SetName(ref.Name)
			scaler.SetOwnerReferences(owner(parent, d.ParentGVK.Kind, ref.APIVersion))
			must(t, unstructured.SetNestedField(scaler.Object, int64(3), "spec", "replicas"))
			must(t, src.Client.Create(ctx, scaler))
			if src.policy().Retains(ctx, primary, peer, policy) == nil {
				t.Fatal("unknown scaler policy allowed a drain")
			}
		}
		hpa := &autoscaling.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Name: "autoscale", Namespace: src.Namespace},
			Spec:       autoscaling.HorizontalPodAutoscalerSpec{ScaleTargetRef: ref, MinReplicas: ptr.To(int32(1)), MaxReplicas: 8},
		}
		must(t, src.Client.Create(ctx, hpa))
		if src.policy().Retains(ctx, primary, peer, policy) == nil || src.policy().Retains(ctx, peer, primary, policy) == nil {
			t.Fatal("scale-in can remove a required replica")
		}
		hpa.Spec.MinReplicas = ptr.To(int32(2))
		must(t, src.Client.Update(ctx, hpa))
		must(t, src.policy().Retains(ctx, primary, peer, policy))
		peer.State.GroupIndex = intstr.FromString("hash")
		if src.policy().Retains(ctx, primary, peer, policy) == nil {
			t.Fatal("assumed which hash replica survives")
		}
		peer.State.GroupIndex = intstr.FromInt32(1)
		if external {
			must(t, unstructured.SetNestedField(scaler.Object, int64(1), "spec", "replicas"))
			must(t, src.Client.Update(ctx, scaler))
			if src.policy().Retains(ctx, primary, peer, policy) == nil {
				t.Fatal("missed pending scale-in")
			}
		}
	}
}
