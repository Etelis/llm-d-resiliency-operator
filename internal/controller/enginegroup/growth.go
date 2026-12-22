// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Reserve first, then recheck the live set before admitting a planned
// drain. The last claimant to write must see all earlier claims, including
// retiring replicas. A failed resourceVersion check invalidates the pass.
func (rec *Reconciler) claims(ctx context.Context, group *api.EngineGroup) (int, error) {
	if group.Spec.Set.UID == "" || group.UID == "" || group.ResourceVersion == "" || group.DeletionTimestamp != nil ||
		!slices.Contains(group.Finalizers, api.Finalizer) {
		return 0, r.ErrCheckpoint
	}
	var groups api.EngineGroupList
	if err := rec.Reader.List(ctx, &groups, client.InNamespace(group.Namespace)); err != nil {
		return 0, err
	}
	seen, count := false, 0
	for i := range groups.Items {
		g := &groups.Items[i]
		if g.Spec.Set.UID != group.Spec.Set.UID {
			continue
		}
		if g.UID == group.UID {
			seen = g.ResourceVersion == group.ResourceVersion
		}
		for j := range g.Status.Replicas {
			if g.Status.Replicas[j].GrowthClaim != "" {
				count++
			}
		}
	}
	if !seen {
		return 0, errStale
	}
	return count, nil
}

func (rec *Reconciler) admit(ctx context.Context, group *api.EngineGroup, jobs []work, cfg *r.Config) {
	if !slices.ContainsFunc(jobs, func(job work) bool { return job.request != nil }) {
		return
	}
	used, listErr := rec.claims(ctx, group)
	if listErr != nil {
		ctrl.LoggerFrom(ctx).Error(listErr, "read growth claims")
	}
	for i := range jobs {
		job := &jobs[i]
		if job.request == nil {
			continue
		}
		if listErr != nil {
			job.report(true, "GrowthDeferred")
			job.delay = cfg.ObservationInterval
			continue
		}
		if job.State.GrowthClaim == api.GrowthPending {
			used--
		}
		if used >= cfg.MaxConcurrentGrowthPerSet {
			r.CancelClaim(&job.State)
			job.delay = wait.Jitter(cfg.ObservationInterval, 0.5)
			job.report(false, "GrowthLimitReached")
			continue
		}
		if err := r.Stage(&job.State, job.sample.Observation, job.request, cfg, string(uuid.NewUUID()), time.Now()); err != nil {
			job.fail(group, "InvalidGrowthClaim")
			if job.State.GrowthClaim != "" {
				used++
			}
			continue
		}
		used++
		job.report(false, job.request.Step)
	}
}

// Keep one verified route in a multi-replica LWS. A claim and an unissued
// planned drain can still be abandoned in the same status write.
func keepServing(jobs []work) {
	var keep *work
	for i := range jobs {
		job := &jobs[i]
		st := &job.State
		if !job.active || !servingRoute(st) || !meta.IsStatusConditionTrue(st.Conditions, "Available") {
			continue
		}
		if st.GrowthClaim == "" {
			return
		}
		if job.request != nil || job.drainProof != nil {
			keep = job
		}
	}
	if keep != nil {
		if keep.drainProof != nil {
			summarize(&keep.Replica, keep.drainProof, true)
			keep.drainProof = nil
		}
		keep.State.Pending = nil
		keep.State.GrowthClaim = ""
		keep.report(false, "WaitingForServingPeer")
	}
}
