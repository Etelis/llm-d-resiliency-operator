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
	first   time.Time
	expires time.Time
}

func (obs *observation) terminal() bool {
	return obs.Snapshot != nil && slices.ContainsFunc(obs.Snapshot.Samples, func(s r.Sample) bool {
		return s.State == r.Terminal
	})
}

func (rec *Reconciler) observe(ctx context.Context, job *work, view *r.Topology) r.Observation {
	return rec.read(ctx, &job.sample, job.UID, &view.Target, job.delay)
}

func (rec *Reconciler) read(ctx context.Context, prior *observation, uid types.UID,
	target *r.Target, delay time.Duration,
) r.Observation {
	start := time.Now()
	snapshot := rec.Engine.Observe(ctx, target)
	reply := time.Now()
	if snapshot == nil || ctx.Err() != nil {
		*prior = observation{}
		return r.Observation{}
	}
	// A first sample has zero elapsed proof. Only a later read can use
	// the time of this reply as the start of its confirmation window.
	obs := r.Observation{Snapshot: snapshot, Started: start, Since: start}
	first := reply
	if prior.uid == uid && prior.Snapshot != nil && start.Before(prior.expires) && target.Same(prior.target) &&
		prior.Snapshot.Expected == snapshot.Expected && sameLosses(prior.Snapshot.Samples, snapshot.Samples) {
		first, obs.Since = prior.first, prior.first
	}
	*prior = observation{Observation: obs, uid: uid, target: target, first: first, expires: reply.Add(rec.timeout() + 2*delay)}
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
	job.State, job.request, job.dispatch = st, nil, nil
	job.delay = time.Second
	job.sample = observation{}
	job.clearObservation(reason)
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
		if a.Member != b.Member || a.LayoutVerified != b.LayoutVerified || (a.State == r.Unknown) != (b.State == r.Unknown) {
			return false
		}
		if a.State != r.Terminal && b.State != r.Terminal {
			continue
		}
		if a.State != b.State {
			return false
		}
	}
	return true
}
