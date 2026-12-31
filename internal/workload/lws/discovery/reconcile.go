// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"errors"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func (b *binding) spec(set *unstructured.Unstructured) api.GroupSpec {
	return api.GroupSpec{Set: api.Ref{Name: b.owner.Name, UID: b.owner.UID}, LWS: Ref(set), Role: b.role}
}

// Set reads enrollment and leader identities without inspecting individual workers.
func (src *LWS) Set(ctx context.Context, key client.ObjectKey) (r.LWSObservation, error) {
	var obs r.LWSObservation
	set := Set()
	err := src.Reader.Get(ctx, key, set)
	if apierrors.IsNotFound(err) || err == nil && set.GetDeletionTimestamp() != nil {
		obs.State = r.LWSGone
		return obs, nil
	}
	if err != nil {
		return obs, err
	}
	obs.Owner = owner(set)
	scope, err := src.resolve(ctx, set)
	if errors.Is(err, ErrUnmanaged) {
		obs.State = r.LWSUnmanaged
		return obs, nil
	}
	if errors.Is(err, ErrChanging) || apierrors.IsNotFound(err) {
		return obs, nil
	}
	if err != nil {
		return obs, err
	}
	obs.Spec = scope.spec(set)
	inv := &r.Inventory{Policy: scope.policy, Mode: scope.mode, Desired: 1}
	count, ok, err := unstructured.NestedInt64(set.Object, "spec", "replicas")
	if err != nil {
		return obs, err
	}
	if count < 0 {
		return obs, nil
	} else if ok {
		inv.Desired = count
	}
	var pods corev1.PodList
	if err := src.Reader.List(ctx, &pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		SetLabel: key.Name, IndexLabel: "0",
	}); err != nil {
		return obs, err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !IsLeader(pod) {
			continue
		}
		binding, _, err := src.identity(ctx, set, pod)
		if err == nil {
			inv.Leaders = append(inv.Leaders, binding)
		} else if !errors.Is(err, ErrChanging) && !apierrors.IsNotFound(err) {
			return obs, err
		}
	}
	slices.SortFunc(inv.Leaders, func(a, b api.ReplicaBinding) int {
		return strings.Compare(a.LeaderPodName, b.LeaderPodName)
	})
	obs.State, obs.Inventory = r.LWSReady, inv
	return obs, nil
}

// A Pod, its LWS and its LWSRecovery all enqueue the same namespaced key.
func (src *LWS) Affected(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj.GetNamespace() != src.Namespace {
		return nil
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		name := pod.Labels[SetLabel]
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: src.Namespace, Name: name}}}
	}
	labels := client.MatchingLabels{}
	if _, ok := obj.(*unstructured.Unstructured); ok {
		labels[ParentLabel] = obj.GetName()
	} else if obj.GetName() != r.ConfigName {
		return nil
	}
	sets := Sets()
	if err := src.Reader.List(ctx, sets, client.InNamespace(src.Namespace), labels); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list affected LWSs")
		return nil
	}
	keys := make([]reconcile.Request, len(sets.Items))
	for i := range sets.Items {
		keys[i].NamespacedName = client.ObjectKeyFromObject(&sets.Items[i])
	}
	return keys
}
