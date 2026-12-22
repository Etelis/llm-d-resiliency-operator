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

// This history only confirms repeated terminal samples and coalesces
// duplicate wake-ups. A cold controller must confirm a loss from scratch.
type observation struct {
	r.Observation
	uid     types.UID
	target  *r.Target
	expires time.Time
}

func (rec *Reconciler) observe(ctx context.Context, job *work, view *r.Topology) r.Observation {
	start := time.Now()
	prev := &job.sample
	same := prev.Snapshot != nil && prev.uid == job.UID && start.Before(prev.expires) && view.Target.Same(prev.target)
	if same && job.State.Pending == nil && job.State.GrowthClaim == "" && len(job.State.Faulted)+len(job.State.Unknown) == 0 &&
		start.Sub(prev.Started) < job.delay/2 && slices.Equal(prev.target.Endpoints, view.Target.Endpoints) {
		return prev.Observation
	}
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
	job.State, job.request, job.dispatch = st, nil, nil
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
