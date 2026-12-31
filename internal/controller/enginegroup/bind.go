// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Bind creates the recovery object for the LWS even when it has no leaders. A previous incarnation
// must finish retiring before the shared name can be reused.
func (rec *Reconciler) Bind(ctx context.Context, key client.ObjectKey) (*api.LWSRecovery, *r.Inventory, error) {
	group := &api.LWSRecovery{}
	err := rec.Reader.Get(ctx, key, group)
	switch {
	case apierrors.IsNotFound(err):
		group = nil
	case err != nil:
		return nil, nil, err
	case !r.Bound(group):
		return nil, nil, errors.New("invalid recovery owner or finalizer")
	case group.DeletionTimestamp != nil:
		return group, nil, nil
	}
	obs, err := rec.Discovery.Set(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	if obs.State == r.LWSGone || obs.State == r.LWSUnmanaged ||
		group != nil && obs.Owner.UID != "" && group.Spec.LWS.UID != obs.Owner.UID {
		return nil, nil, rec.remove(ctx, group)
	}
	if obs.State != r.LWSReady || obs.Inventory == nil {
		return group, nil, nil
	}
	spec := obs.Spec
	if group == nil {
		group = &api.LWSRecovery{
			ObjectMeta: metav1.ObjectMeta{
				Name: key.Name, Namespace: key.Namespace, Finalizers: []string{api.Finalizer},
				Labels:          map[string]string{"iro.llm-d.ai/set": spec.Set.Name},
				OwnerReferences: []metav1.OwnerReference{obs.Owner},
			},
			Spec: spec,
		}
		if err := rec.Client.Create(ctx, group); err != nil {
			return nil, nil, err
		}
	}
	if group.Spec != spec {
		return group, nil, nil
	}
	return group, obs.Inventory, nil
}

func (rec *Reconciler) remove(ctx context.Context, group *api.LWSRecovery) error {
	if group == nil {
		return nil
	}
	return client.IgnoreNotFound(rec.Client.Delete(ctx, group, client.Preconditions{
		UID: &group.UID, ResourceVersion: &group.ResourceVersion,
	}))
}
