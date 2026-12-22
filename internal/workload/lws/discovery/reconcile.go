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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const OwnerLabel = "iro.llm-d.ai/set"

func (b *binding) spec(set *unstructured.Unstructured) api.GroupSpec {
	return api.GroupSpec{Set: api.Ref{Name: b.owner.Name, UID: b.owner.UID}, LWS: Ref(set), Role: b.role}
}

// Load binds the LWS even when it has no leaders. A previous incarnation
// must finish retiring before the shared name can be reused.
func (src *Source) Load(ctx context.Context, key client.ObjectKey) (*api.EngineGroup, *r.Inventory, error) {
	group := &api.EngineGroup{}
	err := src.Reader.Get(ctx, key, group)
	switch {
	case apierrors.IsNotFound(err):
		group = nil
	case err != nil:
		return nil, nil, err
	case group.Spec.LWS.Name != key.Name || !owns(group, SetGVK.Kind, SetVersion, group.Spec.LWS) ||
		!slices.Contains(group.Finalizers, api.Finalizer):
		return nil, nil, ErrChanging
	case group.DeletionTimestamp != nil:
		return group, nil, nil
	}
	set := Set()
	err = src.Reader.Get(ctx, key, set)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, nil, err
	}
	if err != nil || set.GetDeletionTimestamp() != nil || group != nil && group.Spec.LWS != Ref(set) {
		return nil, nil, src.remove(ctx, group)
	}
	scope, err := src.resolve(ctx, set)
	if errors.Is(err, ErrUnmanaged) {
		if group != nil && checkpointed(group) {
			return group, nil, nil
		}
		return nil, nil, src.remove(ctx, group)
	}
	if errors.Is(err, ErrChanging) || apierrors.IsNotFound(err) {
		return group, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	spec := scope.spec(set)
	if group == nil {
		group = &api.EngineGroup{
			ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Namespace: key.Namespace, Finalizers: []string{api.Finalizer},
				Labels:          map[string]string{OwnerLabel: scope.owner.Name},
				OwnerReferences: []metav1.OwnerReference{owner(set)},
			},
			Spec: spec,
		}
		if err := src.Client.Create(ctx, group); err != nil {
			return nil, nil, err
		}
	}
	if group.Spec != spec {
		return group, nil, nil
	}
	inv := &r.Inventory{Mode: scope.mode, Desired: 1}
	count, ok, err := unstructured.NestedInt64(set.Object, "spec", "replicas")
	if err != nil {
		return nil, nil, err
	}
	if count < 0 {
		return group, nil, nil
	} else if ok {
		inv.Desired = count
	}
	var pods corev1.PodList
	if err := src.Reader.List(ctx, &pods, client.InNamespace(key.Namespace), client.MatchingLabels{
		SetLabel: key.Name, IndexLabel: "0",
	}); err != nil {
		return nil, nil, err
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
			return nil, nil, err
		}
	}
	slices.SortFunc(inv.Leaders, func(a, b api.ReplicaBinding) int {
		return strings.Compare(a.LeaderPodName, b.LeaderPodName)
	})
	return group, inv, nil
}

func (src *Source) remove(ctx context.Context, group *api.EngineGroup) error {
	if group == nil {
		return nil
	}
	return client.IgnoreNotFound(src.Client.Delete(ctx, group, client.Preconditions{
		UID: &group.UID, ResourceVersion: &group.ResourceVersion,
	}))
}

func checkpointed(group *api.EngineGroup) bool {
	for i := range group.Status.Replicas {
		if r.Checkpointed(&group.Status.Replicas[i]) {
			return true
		}
	}
	return false
}

// A Pod, its LWS and its EngineGroup all enqueue the same namespaced key.
func (src *Source) Affected(ctx context.Context, obj client.Object) []reconcile.Request {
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
	if err := src.Client.List(ctx, sets, client.InNamespace(src.Namespace), labels); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list affected LWSs")
		return nil
	}
	keys := make([]reconcile.Request, len(sets.Items))
	for i := range sets.Items {
		keys[i].NamespacedName = client.ObjectKeyFromObject(&sets.Items[i])
	}
	return keys
}
