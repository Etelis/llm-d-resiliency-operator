// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// A replacement can reuse the ordinal or name, never a checkpoint. Keep
// retiring participants in the inventory until they can no longer run.
func replicas(group *api.EngineGroup, inv *r.Inventory) []work {
	var jobs []work
	for i := range group.Status.Replicas {
		state := group.Status.Replicas[i].DeepCopy()
		jobs = append(jobs, work{Replica: r.Replica{EngineGroup: group, State: *state}})
	}
	if inv == nil {
		return jobs
	}
	for _, b := range inv.Leaders {
		i := slices.IndexFunc(jobs, func(job work) bool {
			st := &job.State
			return st.LeaderPodUID == b.LeaderPodUID || st.LeaderPodName == b.LeaderPodName ||
				st.GroupKey == b.GroupKey || st.GroupIndex == b.GroupIndex
		})
		if i >= 0 {
			jobs[i].active = jobs[i].State.ReplicaBinding == b
			continue
		}
		jobs = append(jobs, work{active: true, Replica: r.Replica{EngineGroup: group, State: api.ReplicaStatus{ReplicaBinding: b}}})
	}
	return jobs
}

func (rec *Reconciler) withdraw(ctx context.Context, job *work, cfg *r.Config) error {
	plan, err := r.Plan(&job.State, r.Observation{}, cfg, time.Now(), job.id)
	if err != nil {
		return err
	}
	if plan.Action != r.Withdraw {
		job.apply(&plan)
		return nil
	}
	// A prior offer authorizes only its exact compensating close, even after
	// forward actions have been suspended. The observe Role cannot patch Pods.
	done, err := rec.Ops.Withdraw(ctx, &job.Replica)
	if errors.Is(err, r.ErrOfferChanged) {
		job.hold("RoutingChanged")
		return nil
	}
	if apierrors.IsForbidden(err) {
		job.hold("WithdrawalRequired")
		return nil
	}
	job.delay = plan.RequeueAfter
	if err != nil || !done {
		return err
	}
	if !job.active && job.State.RouteID == "" {
		job.hold("WaitingForPodRemoval")
		return nil
	}
	revoked := job.State.RouteID != ""
	if !revoked && (cfg == nil || !rec.Enabled) {
		job.hold("OfferWithdrawn")
		return nil
	}
	if err := r.Finish(plan.Next, nil, cfg, job.id, time.Now()); err != nil {
		return err
	}
	job.State = *plan.Next
	if revoked {
		job.report(true, "RouteRevoked")
		return nil
	}
	job.delay = cfg.ProgressInterval
	job.report(false, "OfferWithdrawn")
	return nil
}

// A leader can disappear before its workers. Close only its exact offer
// and retain the checkpoint until the last recorded participant is gone.
func (rec *Reconciler) retire(ctx context.Context, job *work, cfg *r.Config, inv *r.Inventory) error {
	st := &job.State
	if !r.Checkpointed(st) {
		job.remove = true
		return nil
	}
	leader := api.Ref{Name: st.LeaderPodName, UID: st.LeaderPodUID}
	gone, err := rec.gone(ctx, leader)
	if err != nil {
		return err
	}
	if gone {
		job.remove, err = rec.workersGone(ctx, st, leader)
		if err != nil || job.remove {
			return err
		}
		if inv != nil && inv.Mode == api.Recover && rec.Enabled && cfg != nil && r.CanWithdraw(st) {
			if err := r.Stage(st, r.Observation{}, &r.Decision{Step: r.Withdraw}, cfg, job.id, time.Now()); err != nil {
				return err
			}
			job.clearObservation("LeaderReplaced")
			job.report(false, r.Withdraw)
			job.delay = cfg.ProgressInterval
			return nil
		}
	}
	if st.Pending != nil && st.Pending.Kind == r.Withdraw {
		return rec.withdraw(ctx, job, cfg)
	}
	if inv == nil && job.DeletionTimestamp == nil {
		job.hold("TopologyUnavailable")
	} else {
		job.hold("WaitingForPodRemoval")
	}
	return nil
}

func (rec *Reconciler) workersGone(ctx context.Context, st *api.ReplicaStatus, leader api.Ref) (bool, error) {
	peers := slices.Clone(st.Admitted)
	if st.Excluded != nil {
		peers = append(peers, *st.Excluded)
	}
	if st.Pending != nil {
		peers = append(peers, st.Pending.Joining...)
	}
	for _, member := range peers {
		if member.Pod == leader {
			continue
		}
		if gone, err := rec.gone(ctx, member.Pod); err != nil || !gone {
			return false, err
		}
	}
	return true, nil
}

func (rec *Reconciler) gone(ctx context.Context, ref api.Ref) (bool, error) {
	if ref.Name == "" || ref.UID == "" {
		return false, r.ErrCheckpoint
	}
	pod := &corev1.Pod{}
	err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: ref.Name}, pod)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return err == nil && pod.UID != ref.UID, err
}
