// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// A replacement can reuse the ordinal or name, never a checkpoint. Keep
// retiring participants in the inventory until they can no longer run.
func replicas(group *api.LWSRecovery, inv *r.Inventory) []work {
	var jobs []work
	for i := range group.Status.Replicas {
		state := group.Status.Replicas[i].DeepCopy()
		jobs = append(jobs, work{Replica: r.Replica{LWSRecovery: group, State: *state}})
	}
	if inv == nil || group.DeletionTimestamp != nil || inv.Desired == 0 {
		return jobs
	}
	remaining := enrollmentRoom(group)
	inv.Unmanaged = 0
	for _, b := range inv.Leaders {
		i := slices.IndexFunc(jobs, func(job work) bool {
			st := &job.State
			return st.LeaderPodUID == b.LeaderPodUID || st.LeaderPodName == b.LeaderPodName ||
				st.GroupKey == b.GroupKey || st.GroupIndex == b.GroupIndex
		})
		if i >= 0 {
			jobs[i].active = jobs[i].State.ReplicaBinding == b && jobs[i].State.Retirement == nil
			continue
		}
		if !boundedBinding(&b) || reservation(b.Size) > remaining {
			inv.Unmanaged++
			continue
		}
		remaining -= reservation(b.Size)
		jobs = append(jobs, work{active: true, Replica: r.Replica{LWSRecovery: group, State: api.ReplicaStatus{ReplicaBinding: b}}})
	}
	return jobs
}

func (rec *Reconciler) retiring(ctx context.Context, job *work, inv *r.Inventory) (bool, error) {
	if job.DeletionTimestamp != nil || inv != nil && inv.Desired == 0 {
		return true, nil
	}
	leader := &corev1.Pod{}
	key := client.ObjectKey{Namespace: rec.Namespace, Name: job.State.LeaderPodName}
	err := rec.Reader.Get(ctx, key, leader)
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	return leader.UID != job.State.LeaderPodUID || leader.DeletionTimestamp != nil, err
}

func (rec *Reconciler) startRetirement(ctx context.Context, job *work, inv *r.Inventory) error {
	st := &job.State
	retiring, err := rec.retiring(ctx, job, inv)
	if err != nil {
		return err
	}
	if !retiring {
		job.hold("TopologyUnavailable")
		return nil
	}
	st.Retirement = &api.Retirement{ID: job.id}
	job.clearObservation("Retiring")
	job.report(true, "Retiring")
	job.delay = time.Second
	return nil
}

// Retirement is irreversible. Keep the original command, joining identities and
// claim alongside the authority to close the exact route, even with no settings.
func (rec *Reconciler) retire(ctx context.Context, job *work, inv *r.Inventory) error {
	st := &job.State
	if !r.Checkpointed(st) && st.Retirement == nil {
		job.remove = true
		return nil
	}
	if st.Version != r.Version {
		job.hold("UnknownCheckpoint")
		return nil
	}
	if st.Retirement == nil {
		return rec.startRetirement(ctx, job, inv)
	}
	job.clearObservation("Retiring")
	job.delay = 5 * time.Second
	// Complete a partial withdrawal even when a different participant is missing.
	// Even a paused manager may finish withdrawing an existing offer.
	// An observe-only Role cannot patch Pods and retains the finalizer.
	done, err := rec.closeOffers(ctx, job, st.Retirement.ID)
	waiting, count, readErr := rec.participants(ctx, st)
	if readErr != nil {
		return readErr
	}
	if count == 0 && err == nil && done {
		job.remove = true
		return nil
	}
	reason := "WaitingForIsolation"
	switch {
	case errors.Is(err, r.ErrOfferChanged):
		reason = "RoutingChanged"
	case apierrors.IsForbidden(err):
		reason = "WithdrawalRequired"
	case err != nil || !done:
		reason = "AwaitingWithdrawal"
		job.delay = time.Second
	}
	job.report(true, reason)
	blocked := meta.FindStatusCondition(st.Conditions, "Blocked")
	if count > 0 {
		blocked.Message = fmt.Sprintf("%s: %d unresolved, including Pod %s (UID %s)", reason, count, waiting.Name, waiting.UID)
	}
	return nil
}

func (rec *Reconciler) closeOffers(ctx context.Context, job *work, id string) (bool, error) {
	replica := job.Replica
	st := &replica.State
	st.Pending = &api.Action{Kind: r.Withdraw, ID: id, Issued: true}
	if len(st.Admitted) == 0 && st.Excluded == nil {
		return true, nil
	}
	return rec.Ops.Withdraw(ctx, &replica)
}

// Losing the Pod object (including name reuse) does not prove process exit.
// A trusted status writer can also attest isolation after out-of-band fencing.
func (rec *Reconciler) participants(ctx context.Context, st *api.ReplicaStatus) (api.Ref, int, error) {
	peers := slices.Clone(st.Admitted)
	if st.Excluded != nil {
		peers = append(peers, *st.Excluded)
	}
	if st.Pending != nil {
		peers = append(peers, st.Pending.Joining...)
	}
	leader := api.Ref{Name: st.LeaderPodName, UID: st.LeaderPodUID}
	if !slices.ContainsFunc(peers, func(m api.Member) bool { return m.Pod == leader }) {
		peers = append(peers, api.Member{Pod: leader})
	}
	var waiting api.Ref
	count := 0
	for i := range peers {
		ref := peers[i].Pod
		if ref.Name == "" || ref.UID == "" {
			return api.Ref{}, 0, r.ErrCheckpoint
		}
		if slices.Contains(st.Retirement.IsolatedPodUIDs, ref.UID) {
			continue
		}
		pod := &corev1.Pod{}
		err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: ref.Name}, pod)
		if err != nil && !apierrors.IsNotFound(err) {
			return api.Ref{}, 0, err
		}
		if err == nil && pod.UID == ref.UID && terminated(pod) {
			st.Retirement.IsolatedPodUIDs = append(st.Retirement.IsolatedPodUIDs, ref.UID)
			continue
		}
		if count == 0 {
			waiting = ref
		}
		count++
	}
	return waiting, count, nil
}

func terminated(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed ||
		len(pod.Spec.Containers) == 0 || len(pod.Status.ContainerStatuses) != len(pod.Spec.Containers) ||
		len(pod.Status.InitContainerStatuses) != len(pod.Spec.InitContainers) ||
		len(pod.Status.EphemeralContainerStatuses) != len(pod.Spec.EphemeralContainers) {
		return false
	}
	for _, states := range [][]corev1.ContainerStatus{
		pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses, pod.Status.EphemeralContainerStatuses,
	} {
		for i := range states {
			exit := states[i].State.Terminated
			if exit == nil || exit.ContainerID == "" || exit.FinishedAt.IsZero() || exit.Reason == "ContainerStatusUnknown" {
				return false
			}
		}
	}
	return true
}
