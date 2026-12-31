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
// interruption. The last claimant to write must see all earlier claims, including
// retiring replicas. A failed resourceVersion check invalidates the pass.
func (rec *Reconciler) claims(ctx context.Context, group *api.LWSRecovery) (budget, error) {
	if group.Spec.Set.UID == "" || group.UID == "" || group.ResourceVersion == "" || group.DeletionTimestamp != nil ||
		!slices.Contains(group.Finalizers, api.Finalizer) {
		return budget{}, r.ErrCheckpoint
	}
	var groups api.LWSRecoveryList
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
		if !job.request {
			continue
		}
		if first == nil || job.State.GrowthClaim == api.GrowthPending && first.State.GrowthClaim == "" ||
			job.State.GrowthClaim == first.State.GrowthClaim && job.State.LeaderPodUID < first.State.LeaderPodUID {
			first = job
		}
	}
	return first
}

func (rec *Reconciler) admit(ctx context.Context, group *api.LWSRecovery, jobs []work, cfg *r.Config) {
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
		if !job.request {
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
// Every contender still needs a fresh list within the limit before dispatch.
func (count budget) apply(job *work, first bool, cfg *r.Config) {
	pending := job.State.GrowthClaim == api.GrowthPending
	canReserve := first && !count.busy
	limit := cfg.MaxConcurrentGrowthPerSet
	if canReserve && (count.used < limit || pending && count.used == limit) {
		job.State.GrowthClaim = api.GrowthPending
		if pending {
			job.State.GrowthClaim = api.GrowthAdmitted
		}
		job.report(false, "DisruptionReserved")
		return
	}
	if !canReserve || count.ahead >= limit {
		job.State.GrowthClaim = ""
	}
	job.delay = cfg.ObservationInterval
	job.report(false, "GrowthLimitReached")
}

func (job *work) disruptive() bool {
	return job.dispatch != nil && job.State.Pending.Disruptive
}

// A verified peer covers a planned interruption only on the same settled revision.
func (rec *Reconciler) keepServing(ctx context.Context, jobs []work, cfg *r.Config, inv *r.Inventory) {
	for i := range jobs {
		job := &jobs[i]
		if !job.disruptive() && (!job.request || job.State.GrowthClaim == "") {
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
		if rec.Disruption == nil {
			job.deferGrowth(cfg, "WaitingForScaleProtection")
			continue
		}
		if job.disruptive() {
			job.dispatch.peer = peer
			continue
		}
		check, cancel := context.WithTimeout(ctx, rec.timeout())
		err := rec.Disruption.Retains(check, &job.Replica, peer.replica(), policy)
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
		if peer != job && peer.dispatch == nil && peer.active && !peer.unsettled && peer.serving && peer.State.GrowthClaim == "" &&
			peer.State.Revision == job.State.Revision && peer.State.Pending == nil &&
			time.Now().Before(peer.verified.Add(peer.ttl)) {
			return peer
		}
	}
	return nil
}

func (job *work) deferGrowth(cfg *r.Config, reason string) {
	if job.dispatch != nil {
		job.restoreBudget()
	}
	if action := job.State.Pending; action == nil || !action.Issued {
		job.State.Pending = nil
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
	view, err := rec.Discovery.Replica(ctx, peer)
	if err != nil || !validView(peer, view) || view.Policy != run.view.Policy ||
		view.Target.Model != run.view.Target.Model || view.Target.Engine != run.view.Target.Engine ||
		!r.Published(&view.Target, peer.State.Admitted) {
		return false
	}
	plugin := rec.Engines[view.Target.Engine]
	snap := plugin.Observe(ctx, &view.Target)
	if !complete(&view.Target, snap, &peer.State) {
		return false
	}
	in := r.Input{Target: &view.Target, State: peer.State.DeepCopy(), Snapshot: snap}
	plan := enginePlan(plugin, in)
	if plan.Kind == r.Command && plan.Disruptive && safeAction(&in, &plan) {
		plan = r.Decision{Kind: r.Ready, Admitted: peer.State.Admitted, Excluded: peer.State.Excluded}
	}
	return plan.Kind == r.Ready && sameRoster(&peer.State, &plan) &&
		rec.verify(ctx, &in, &plan) && rec.current(ctx, peer, view)
}

func (rec *Reconciler) permit(ctx context.Context, job *work) bool {
	run := job.dispatch
	claims, err := rec.claims(ctx, job.LWSRecovery)
	if err != nil || claims.used > run.cfg.MaxConcurrentGrowthPerSet || !claims.busy ||
		job.State.GrowthClaim != api.GrowthAdmitted || run.view.Policy.Unsettled || run.view.Policy.Invalid {
		return false
	}
	if !rec.peerReady(ctx, run) {
		run.peerLost = run.peer != nil
		return false
	}
	return rec.Disruption != nil && rec.Disruption.Retains(ctx, &job.Replica, run.peer.replica(), run.view.Policy) == nil
}
