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
	// One drain per LWS. Multiple unacknowledged closes could otherwise
	// wait on each other after the last unclaimed replica scales away.
	busy := slices.ContainsFunc(group.Status.Replicas, func(st api.ReplicaStatus) bool {
		return st.GrowthClaim == api.GrowthAdmitted
	})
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
		if busy || used >= cfg.MaxConcurrentGrowthPerSet {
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
		busy = true
		job.report(false, job.request.Step)
	}
}

func (job *work) firstClose() bool {
	return job.dispatch != nil && job.State.Pending.Kind == r.Drain
}

// A planned close needs a verified peer on this LWS. After a lost
// acknowledgement, keep the claim until a possible late patch settles.
func keepServing(jobs []work, cfg *r.Config) {
	for i := range jobs {
		job := &jobs[i]
		st := &job.State
		if job.active && st.GrowthClaim == "" && servingRoute(st) && meta.IsStatusConditionTrue(st.Conditions, "Available") {
			return
		}
	}
	for i := range jobs {
		job := &jobs[i]
		if !job.firstClose() && (job.request == nil || job.State.GrowthClaim == "") {
			continue
		}
		if action := job.State.Pending; action == nil || !action.Issued {
			job.State.Pending = nil
			job.State.GrowthClaim = ""
		}
		job.dispatch = nil
		job.delay = wait.Jitter(cfg.ObservationInterval, 0.5)
		job.report(job.State.Pending != nil, "WaitingForServingPeer")
	}
}
