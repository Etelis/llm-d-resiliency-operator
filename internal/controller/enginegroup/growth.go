// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type budget struct {
	used  int
	ahead int
	busy  bool
}

// Reserve first, then recheck the live set before admitting a planned
// drain. The last claimant to write must see all earlier claims, including
// retiring replicas. A failed resourceVersion check invalidates the pass.
func (rec *Reconciler) claims(ctx context.Context, group *api.EngineGroup) (budget, error) {
	if group.Spec.Set.UID == "" || group.UID == "" || group.ResourceVersion == "" || group.DeletionTimestamp != nil ||
		!slices.Contains(group.Finalizers, api.Finalizer) {
		return budget{}, r.ErrCheckpoint
	}
	var groups api.EngineGroupList
	if err := rec.Reader.List(ctx, &groups, client.InNamespace(group.Namespace)); err != nil {
		return budget{}, err
	}
	seen := false
	var count budget
	for i := range groups.Items {
		g := &groups.Items[i]
		if g.Spec.Set.UID != group.Spec.Set.UID {
			continue
		}
		if g.UID == group.UID {
			seen = g.ResourceVersion == group.ResourceVersion
		}
		for j := range g.Status.Replicas {
			switch g.Status.Replicas[j].GrowthClaim {
			case "":
				continue
			case api.GrowthPending:
				if g.UID < group.UID {
					count.ahead++
				}
			default:
				count.ahead++
				count.busy = count.busy || g.UID == group.UID
			}
			count.used++
		}
	}
	if !seen {
		return budget{}, errStale
	}
	return count, nil
}

// A persisted reservation precedes a new request. UIDs break ties in
// the list-map independently of API order or observation completion.
func candidate(jobs []work) *work {
	var first *work
	for i := range jobs {
		job := &jobs[i]
		if job.request == nil {
			continue
		}
		if first == nil || job.State.GrowthClaim == api.GrowthPending && first.State.GrowthClaim == "" ||
			job.State.GrowthClaim == first.State.GrowthClaim && job.State.LeaderPodUID < first.State.LeaderPodUID {
			first = job
		}
	}
	return first
}

func (rec *Reconciler) admit(ctx context.Context, group *api.EngineGroup, jobs []work, cfg *r.Config) {
	first := candidate(jobs)
	if first == nil {
		return
	}
	count, err := rec.claims(ctx, group)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "read growth claims")
	}
	for i := range jobs {
		job := &jobs[i]
		if job.request == nil {
			continue
		}
		if err != nil {
			job.report(true, "GrowthDeferred")
			job.delay = cfg.ObservationInterval
			continue
		}
		count.apply(job, first == job, cfg)
	}
}

// A tie chooses who keeps a pending claim, never who may skip a claim.
// Every contender still needs a fresh list within the limit before draining.
func (count budget) apply(job *work, first bool, cfg *r.Config) {
	pending := job.State.GrowthClaim == api.GrowthPending
	canReserve := first && !count.busy
	limit := cfg.MaxConcurrentGrowthPerSet
	if canReserve && (count.used < limit || pending && count.used == limit) {
		job.apply(job.request)
		return
	}
	if !canReserve || count.ahead >= limit {
		r.CancelClaim(&job.State)
	}
	job.delay = cfg.ObservationInterval
	job.report(false, "GrowthLimitReached")
}

func (job *work) firstClose() bool {
	return job.dispatch != nil && job.State.Pending.Kind == r.Drain
}

// A planned close needs a verified peer on this LWS. After a lost
// acknowledgement, keep the claim until a possible late patch settles.
func keepServing(jobs []work, cfg *r.Config) {
	for i := range jobs {
		job := &jobs[i]
		if job.active && job.serving && job.State.GrowthClaim == "" {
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
		job.delay = cfg.ObservationInterval
		job.report(job.State.Pending != nil, "WaitingForServingPeer")
	}
}
