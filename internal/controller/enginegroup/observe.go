// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Recheck every peer before authorizing a drain. Only terminal evidence
// carries over between passes, and a new manager confirms it from scratch.
type observation struct {
	r.Observation
	uid     types.UID
	target  *r.Target
	expires time.Time
}

func (obs *observation) terminal() bool {
	return obs.Snapshot != nil && slices.ContainsFunc(obs.Snapshot.Samples, func(s r.Sample) bool {
		return s.State == r.Terminal
	})
}

func (rec *Reconciler) observe(ctx context.Context, job *work, view *r.Topology) r.Observation {
	start := time.Now()
	prev := &job.sample
	same := prev.Snapshot != nil && prev.uid == job.UID && start.Before(prev.expires) && view.Target.Same(prev.target)
	snapshot := rec.Engine.Observe(ctx, &view.Target)
	obs := r.Observation{Snapshot: snapshot, Started: start, Since: start}
	if same && snapshot != nil && sameLosses(prev.Snapshot.Samples, snapshot.Samples) {
		obs.Since = prev.Since
	}
	job.sample = observation{Observation: obs, uid: job.UID, target: &view.Target, expires: start.Add(rec.timeout() + 2*job.delay)}
	return obs
}

func (job *work) fail(group *api.EngineGroup, reason string) {
	st := api.ReplicaStatus{ReplicaBinding: job.State.ReplicaBinding}
	for i := range group.Status.Replicas {
		if before := &group.Status.Replicas[i]; before.LeaderPodUID == st.LeaderPodUID {
			st = *before.DeepCopy()
			break
		}
	}
	job.State, job.request, job.dispatch, job.drainProof = st, nil, nil, nil
	job.delay = time.Second
	job.sample = observation{}
	clearObservation(&job.Replica, reason)
	job.report(true, reason)
}

// A peer can move from diagnosis to waiting while the same worker is gone.
// Confirm the same loss across both states.
func sameLosses(before, after []r.Sample) bool {
	if len(before) != len(after) {
		return false
	}
	for i := range before {
		a, b := &before[i], &after[i]
		if a.State != r.Terminal && b.State != r.Terminal {
			continue
		}
		if a.State != b.State || a.Member != b.Member || a.LayoutVerified != b.LayoutVerified {
			return false
		}
	}
	return true
}
