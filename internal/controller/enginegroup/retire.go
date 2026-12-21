// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func (rec *Reconciler) withdraw(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus) (ctrl.Result, error) {
	if group.DeletionTimestamp != nil {
		rec.Observer.Forget(client.ObjectKeyFromObject(group))
		gone, err := rec.departed(ctx, group)
		if err != nil {
			return ctrl.Result{}, err
		}
		if gone {
			return rec.finalize(ctx, group, before)
		}
	}
	// A prior offer authorizes only its exact compensating close, even after
	// forward actions have been suspended. The observe Role cannot patch Pods.
	done, err := rec.Ops.Withdraw(ctx, group)
	if apierrors.IsForbidden(err) {
		return rec.hold(ctx, group, before, "WithdrawalRequired")
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if !done {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	if group.DeletionTimestamp != nil {
		return rec.retire(ctx, group, before)
	}
	if group.Status.RouteID != "" {
		if err := r.Finish(&group.Status, nil, nil, string(uuid.NewUUID()), time.Now()); err != nil {
			return ctrl.Result{}, err
		}
		return rec.save(ctx, group, before, "Blocked", "RouteRevoked", time.Second)
	}
	cfg, err := rec.config(ctx)
	if err != nil || !rec.Enabled || group.Spec.Mode != api.Recover {
		return rec.hold(ctx, group, before, "OfferWithdrawn")
	}
	if err := r.Finish(&group.Status, nil, &cfg, string(uuid.NewUUID()), time.Now()); err != nil {
		return ctrl.Result{}, err
	}
	return rec.save(ctx, group, before, "Recovering", "OfferWithdrawn", cfg.ProgressInterval)
}

func (rec *Reconciler) retire(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(group, api.Finalizer) {
		return ctrl.Result{}, nil
	}
	status := &group.Status
	if status.Pending != nil && status.Pending.Kind == r.Resume {
		return rec.hold(ctx, group, before, "WithdrawingBeforeRetirement")
	}
	if status.Pending != nil || status.DrainID != "" || status.Excluded != nil || status.RouteID != "" {
		gone, err := rec.departed(ctx, group)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !gone {
			clearObservation(group, "Retiring")
			return rec.save(ctx, group, before, "Retiring", "WaitingForPodRemoval", 5*time.Second)
		}
	}
	return rec.finalize(ctx, group, before)
}

// Retain an ambiguous command and its reservation while any original
// participant could still run. A successor with the same name is a new Pod.
func (rec *Reconciler) departed(ctx context.Context, group *api.EngineGroup) (bool, error) {
	status := &group.Status
	members := slices.Clone(status.Admitted)
	if status.Excluded != nil {
		members = append(members, *status.Excluded)
	}
	if status.Pending != nil {
		members = append(members, status.Pending.Joining...)
	}
	refs := map[api.Ref]bool{{Name: group.Spec.LeaderPodName, UID: group.Spec.LeaderPodUID}: true}
	for _, member := range members {
		refs[member.Pod] = true
	}
	for ref := range refs {
		if ref.Name == "" || ref.UID == "" {
			return false, r.ErrCheckpoint
		}
		pod := &corev1.Pod{}
		err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: ref.Name}, pod)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		if pod.UID == ref.UID {
			return false, nil
		}
	}
	return true, nil
}

func (rec *Reconciler) finalize(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus) (ctrl.Result, error) {
	if group.Status.Reservation != nil {
		r.Release(&group.Status)
		return rec.save(ctx, group, before, "Retiring", "ReleasingRepairSlot", time.Second)
	}
	if controllerutil.RemoveFinalizer(group, api.Finalizer) {
		return ctrl.Result{}, client.IgnoreNotFound(rec.Client.Update(ctx, group))
	}
	return ctrl.Result{}, nil
}
