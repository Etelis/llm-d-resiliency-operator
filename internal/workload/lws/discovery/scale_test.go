// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"
	"testing/synctest"
	"time"

	autoscaling "k8s.io/api/autoscaling/v2"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestScaleInProtectsBothOrdinals(t *testing.T) {
	t.Parallel()
	for _, external := range []bool{false, true} {
		src, parent, set := setup(t)
		ctx := t.Context()
		group := &api.EngineGroup{Spec: api.GroupSpec{Set: d.Ref(parent), LWS: d.Ref(set), Role: "decode"}}
		primary, peer := &r.Replica{EngineGroup: group}, &r.Replica{EngineGroup: group}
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
			if src.Retains(ctx, primary, peer, policy) == nil {
				t.Fatal("unknown scaler policy allowed a drain")
			}
		}
		hpa := &autoscaling.HorizontalPodAutoscaler{
			ObjectMeta: metav1.ObjectMeta{Name: "autoscale", Namespace: src.Namespace},
			Spec:       autoscaling.HorizontalPodAutoscalerSpec{ScaleTargetRef: ref, MinReplicas: ptr.To(int32(1)), MaxReplicas: 8},
		}
		must(t, src.Client.Create(ctx, hpa))
		if src.Retains(ctx, primary, peer, policy) == nil || src.Retains(ctx, peer, primary, policy) == nil {
			t.Fatal("scale-in can remove a required replica")
		}
		hpa.Spec.MinReplicas = ptr.To(int32(2))
		must(t, src.Client.Update(ctx, hpa))
		must(t, src.Retains(ctx, primary, peer, policy))
		peer.State.GroupIndex = intstr.FromString("hash")
		if src.Retains(ctx, primary, peer, policy) == nil {
			t.Fatal("assumed which hash replica survives")
		}
		peer.State.GroupIndex = intstr.FromInt32(1)
		if external {
			must(t, unstructured.SetNestedField(scaler.Object, int64(1), "spec", "replicas"))
			must(t, src.Client.Update(ctx, scaler))
			if src.Retains(ctx, primary, peer, policy) == nil {
				t.Fatal("missed pending scale-in")
			}
		}
	}
}

func TestSingleDrainRequiresSettledOwner(t *testing.T) {
	for _, changed := range []string{"unset", "invalid", "rollout", "revision", "scale"} {
		t.Run(changed, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				run.until(r.Drain)
				parent := d.Parent()
				ctx := t.Context()
				must(t, run.rec.Reader.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: "deepseek"}, parent))
				switch changed {
				case "unset", "invalid":
					annotations := parent.GetAnnotations()
					delete(annotations, d.SingleDrainKey)
					if changed == "invalid" {
						annotations[d.SingleDrainKey] = "yes"
					}
					parent.SetAnnotations(annotations)
				case "rollout":
					must(t, unstructured.SetNestedField(parent.Object, int64(1), "status", "updatingSlices"))
				case "revision":
					must(t, unstructured.SetNestedField(parent.Object, "other", "status", "targetRevision"))
				case "scale":
					must(t, unstructured.SetNestedSlice(parent.Object, []any{map[string]any{
						"name": "decode", "desiredReplicas": int64(2), "replicas": int64(1), "updatedReplicas": int64(1),
					}}, "status", "roleStatuses"))
				}
				must(t, run.rec.Client.Update(ctx, parent))
				for range 3 {
					g := run.tick()
					if g.State.Pending != nil || g.State.GrowthClaim != "" || g.State.RouteID == "" ||
						why(g, "Blocked") != "WaitingForServingPeer" || !meta.IsStatusConditionTrue(g.State.Conditions, "Available") {
						t.Fatalf("interrupted reduced service: %+v", g.State)
					}
				}
			})
		})
	}
}

func TestPeriodicProofTracksGatewayLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		g := run.until("AllMembersServing")
		proof := g.State.RouteProof
		if proof == nil || proof.ExpiresAt.Sub(proof.StartedAt.Time) != time.Minute {
			t.Fatal("missing proof window")
		}
		run.badRoute = true
		time.Sleep(time.Minute)
		lost := run.tick()
		if lost.State.RouteProof != nil || lost.Status.AvailableReplicas != 0 ||
			!meta.IsStatusConditionPresentAndEqual(lost.Status.Conditions, "FullCapacity", metav1.ConditionUnknown) ||
			lost.State.Pending != nil || lost.State.RouteID != g.State.RouteID {
			t.Fatal("unknown gateway left stale service or closed an admitted route")
		}
		run.badRoute = false
		restored := run.tick()
		if restored.Status.AvailableReplicas != 1 || restored.State.RouteProof == nil ||
			!restored.State.RouteProof.StartedAt.After(proof.ExpiresAt.Time) {
			t.Fatal("fresh proof did not restore service")
		}
	})
}
