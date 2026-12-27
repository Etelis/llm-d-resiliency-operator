// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"hash/fnv"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Never use persisted health as authority after a change of manager.
type routeProof struct {
	uid                          types.UID
	binding                      api.ReplicaBinding
	members                      []api.Member
	model, route, command, epoch string
	start, refresh, expiry       time.Time
}

func proofFor(rep *r.Replica, model, route string, start time.Time, cfg *r.Config) *routeProof {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(rep.State.LeaderPodUID))
	ttl := cfg.RouteProofTTL
	// Spread refreshes over the middle of the first half of the budget.
	refresh := ttl/3 + time.Duration(hash.Sum32()%1000)*(ttl/6)/1000
	return &routeProof{
		uid: rep.UID, binding: rep.State.ReplicaBinding, members: slices.Clone(rep.State.Admitted),
		model: model, route: route, command: rep.State.LastCommandID, epoch: rep.State.MembershipEpoch,
		start: start, refresh: start.Add(refresh), expiry: start.Add(ttl),
	}
}

func (p *routeProof) matches(rep *r.Replica, model string, cfg *r.Config) bool {
	return p != nil && p.uid == rep.UID && p.binding == rep.State.ReplicaBinding &&
		p.model == model && p.route == rep.State.RouteID && p.command == rep.State.LastCommandID &&
		p.epoch == rep.State.MembershipEpoch && slices.Equal(p.members, rep.State.Admitted) &&
		p.expiry.Sub(p.start) == cfg.RouteProofTTL
}

func (job *work) unverified() {
	job.serving, job.proof, job.State.RouteProof = false, nil, nil
	condition(&job.Replica, "Available", metav1.ConditionUnknown, "ServiceUnverified")
	condition(&job.Replica, "FullCapacity", metav1.ConditionUnknown, "ServiceUnverified")
}

func (rec *Reconciler) checkRoute(ctx context.Context, job *work, cfg *r.Config, view *r.Topology) {
	if !job.serving {
		job.proof, job.State.RouteProof = nil, nil
		return
	}
	if job.pinFailed || !r.ServingMembers(&job.State, job.sample.Snapshot) {
		job.unverified()
		return
	}
	now := time.Now()
	if !job.proof.matches(&job.Replica, view.Target.Model, cfg) || !now.Before(job.proof.refresh) {
		if rec.Traffic.Routed(ctx, &job.Replica, &view.Target, job.State.RouteID) != nil || ctx.Err() != nil {
			job.unverified()
			return
		}
		job.proof = proofFor(&job.Replica, view.Target.Model, job.State.RouteID, now, cfg)
	}
}

func (job *work) publishProof(now time.Time) {
	if !job.active || !meta.IsStatusConditionTrue(job.State.Conditions, "Available") {
		job.State.RouteProof = nil
		return
	}
	if job.proof == nil || !now.Before(job.proof.expiry) {
		job.unverified()
		return
	}
	job.State.RouteProof = &api.RouteProof{
		StartedAt: metav1.NewMicroTime(job.proof.start.Local().Truncate(time.Microsecond)),
		ExpiresAt: metav1.NewMicroTime(job.proof.expiry.Local().Truncate(time.Microsecond)),
	}
}
