// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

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
		if !job.serving {
			r.CancelClaim(&job.State)
			job.report(false, "AwaitingRoutedDecode")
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

// A verified peer covers a planned interruption only on the same settled revision.
func (rec *Reconciler) keepServing(ctx context.Context, jobs []work, cfg *r.Config, inv *r.Inventory) {
	for i := range jobs {
		job := &jobs[i]
		if !job.firstClose() && (job.request == nil || job.State.GrowthClaim == "") {
			continue
		}
		policy := inv.Policy
		peer := servingPeer(job, jobs)
		single := inv.Desired == 1 && policy.AllowSingle
		if inv.Unmanaged != 0 || policy.Unsettled || policy.Invalid || inv.Desired != int64(len(inv.Leaders)) ||
			!single && (inv.Desired <= 1 || peer == nil) {
			job.deferGrowth(cfg, "WaitingForServingPeer")
			continue
		}
		if job.firstClose() {
			job.dispatch.peer = peer
			continue
		}
		check, cancel := context.WithTimeout(ctx, rec.timeout())
		err := rec.Source.Retains(check, &job.Replica, peer.replica(), policy)
		cancel()
		if err != nil {
			job.deferGrowth(cfg, "WaitingForScaleProtection")
		}
	}
}

func (job *work) replica() *r.Replica {
	if job == nil {
		return nil
	}
	return &job.Replica
}

func servingPeer(job *work, jobs []work) *work {
	for i := range jobs {
		peer := &jobs[i]
		if peer != job && peer.dispatch == nil && peer.active && peer.serving && peer.State.GrowthClaim == "" &&
			peer.State.Revision == job.State.Revision && !peer.sample.Unstable &&
			peer.proof != nil && time.Now().Before(peer.proof.expiry) {
			return peer
		}
	}
	return nil
}

// After a lost acknowledgement an original gate patch can still arrive.
func (job *work) deferGrowth(cfg *r.Config, reason string) {
	if action := job.State.Pending; action == nil || !action.Issued {
		job.State.Pending = nil
		job.State.IncidentDeadline, job.State.AttemptsRemaining = nil, 0
		job.State.GrowthClaim = ""
	}
	job.dispatch = nil
	job.delay = cfg.ObservationInterval
	job.report(job.State.Pending != nil, reason)
}

func (rec *Reconciler) peerReady(ctx context.Context, run *attempt) bool {
	peer := run.peer.replica()
	if peer == nil {
		return run.view.Policy.AllowSingle && run.view.Policy.Desired == 1
	}
	view, err := rec.Source.Inspect(ctx, peer)
	if err != nil || !view.Stable || !view.Isolated || !view.Gated || !view.Target.Recover ||
		view.Policy != run.view.Policy || view.Owner.UID != peer.Spec.Set.UID ||
		view.Target.Model != run.view.Target.Model || !rec.Traffic.Published(peer, &view.Target) ||
		rec.Traffic.Routed(ctx, peer, &view.Target, peer.State.RouteID) != nil {
		return false
	}
	snap := rec.Engine.Observe(ctx, &view.Target)
	if !eligible(peer, view, snap) || !r.ServingMembers(&peer.State, snap) {
		return false
	}
	live, err := rec.Source.Inspect(ctx, peer)
	return err == nil && live.Stable && live.Isolated && live.Gated && live.Owner.UID == view.Owner.UID &&
		live.Policy == view.Policy && live.Target.Same(&view.Target) &&
		rec.Traffic.Published(peer, &live.Target) && ctx.Err() == nil
}

func (rec *Reconciler) permitClose(ctx context.Context, run *attempt) bool {
	claims, err := rec.claims(ctx, run.group.EngineGroup)
	if err != nil || claims.used > run.cfg.MaxConcurrentGrowthPerSet || !claims.busy {
		return false
	}
	if err := rec.Source.Retains(ctx, run.group, run.peer.replica(), run.view.Policy); err != nil {
		return false
	}
	if !rec.peerReady(ctx, run) {
		run.peerLost = run.peer != nil
		return false
	}
	return rec.fence(ctx, run.group, run.cfg, run.view) == nil
}
