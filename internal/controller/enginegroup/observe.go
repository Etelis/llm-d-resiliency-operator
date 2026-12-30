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

// Each manager starts a new confirmation window for terminal and restart evidence.
type observation struct {
	r.Observation
	uid     types.UID
	target  *r.Target
	first   time.Time
	expires time.Time
}

func restarted(old, current *api.Member) bool {
	return old.Slot > 0 && old.Slot == current.Slot && old.Pod.UID != "" && old.Pod == current.Pod &&
		old.ContainerID != "" && current.ContainerID != "" && old.ContainerID != current.ContainerID &&
		current.RestartCount > old.RestartCount
}

func (job *work) confirming() bool {
	snap := job.sample.Snapshot
	if snap == nil {
		return false
	}
	if slices.ContainsFunc(snap.Samples, func(s r.Sample) bool { return s.State == r.Terminal }) {
		return true
	}
	return slices.ContainsFunc(job.State.Admitted, func(m api.Member) bool {
		return m.Slot > 0 && int(m.Slot) < len(snap.Samples) && restarted(&m, &snap.Samples[m.Slot].Member)
	})
}

func (rec *Reconciler) read(ctx context.Context, prior *observation, uid types.UID,
	target *r.Target, delay time.Duration,
) r.Observation {
	start := time.Now()
	snapshot := rec.Engines[target.Engine].Observe(ctx, target)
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
	job.State, job.request, job.dispatch = st, false, nil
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
		if a.Member != b.Member || (a.State == r.Unknown) != (b.State == r.Unknown) {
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
