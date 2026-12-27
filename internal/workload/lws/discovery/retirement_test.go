// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func (run *flow) attestIsolation(group *r.Replica) {
	run.t.Helper()
	for _, pod := range run.pods {
		ledger := group.Status.Replicas[0].Retirement
		ledger.IsolatedPodUIDs = append(ledger.IsolatedPodUIDs, pod.UID)
	}
	must(run.t, run.rec.Client.Status().Update(run.t.Context(), group.EngineGroup))
}

func (run *flow) checkWithdrawn() {
	run.t.Helper()
	for _, pod := range run.pods {
		current := &corev1.Pod{}
		must(run.t, run.rec.Reader.Get(run.t.Context(), client.ObjectKeyFromObject(pod), current))
		if current.Annotations[d.Ports] != "" || !strings.HasPrefix(current.Annotations[d.GateID], "closed/") {
			run.t.Fatalf("Pod %s is still advertised", pod.Name)
		}
	}
}

func TestDeleteWhileOwnerLive(t *testing.T) {
	for _, stage := range []string{"serving", "resume", "partial-drain", "disabled", "missing-settings"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				ctx := t.Context()
				if stage == "resume" {
					run.until(r.Resume)
					run.tick()
				} else {
					run.until("AllMembersServing")
				}
				switch stage {
				case "partial-drain":
					run.fail()
					run.until(r.Drain)
					run.tick()
				case "disabled":
					run.rec.Enabled = false
				case "missing-settings":
					cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: run.key.Namespace}}
					must(t, run.rec.Client.Delete(ctx, cm))
				}
				group := run.read()
				recorder := events.NewFakeRecorder(16)
				run.rec.Recorder = recorder
				must(t, run.rec.Client.Delete(ctx, group.EngineGroup))
				run.fail()
				time.Sleep(10 * time.Minute)
				pending := run.until("Retiring")
				select {
				case event := <-recorder.Events:
					if !strings.Contains(event, "ReplicaRetiring") || !strings.Contains(event, string(run.pods[0].UID)) {
						t.Fatalf("unexpected owner event: %s", event)
					}
				default:
					t.Fatal("no retirement event")
				}
				held := run.until("WaitingForIsolation")
				blocked := meta.FindStatusCondition(held.State.Conditions, "Blocked")
				if len(run.calls) != 0 || held.Status.ObservedReplicas != 0 || held.Status.AvailableReplicas != 0 ||
					!slices.Contains(held.Finalizers, api.Finalizer) || held.State.Retirement.ID != pending.State.Retirement.ID ||
					blocked == nil || !strings.Contains(blocked.Message, string(run.pods[0].UID)) {
					t.Fatalf("unsettled replica lost its checkpoint: %+v", held.State)
				}
				run.checkWithdrawn()
			})
		})
	}
}

func TestRetainJoiningAndExcludedParticipants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		ctx := t.Context()
		before := run.until("AllMembersServing")
		row := &before.Status.Replicas[0]
		lost := row.Admitted[3]
		joining := lost
		joining.Pod.UID = "joining"
		row.Admitted = row.Admitted[:3]
		row.Excluded = &lost
		row.GrowthClaim = api.GrowthAdmitted
		row.Pending = &api.Action{
			Kind: r.Drain, ID: "draining", Issued: true, Joining: []api.Member{joining},
			StartedAt: metav1.NewMicroTime(time.Now()), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
		}
		store := run.rec.Client
		must(t, store.Status().Update(ctx, before.EngineGroup))
		must(t, store.Delete(ctx, before.EngineGroup))
		retiring := run.until("Retiring")
		run.attestIsolation(retiring)
		held := run.tick()
		if held.State.GrowthClaim != api.GrowthAdmitted || held.State.Pending == nil || held.State.Pending.ID != "draining" ||
			!slices.Equal(held.State.Pending.Joining, []api.Member{joining}) ||
			!strings.Contains(meta.FindStatusCondition(held.State.Conditions, "Blocked").Message, string(joining.Pod.UID)) {
			t.Fatalf("released a disputed growth: %+v", held.State)
		}
	})
}

func TestTerminalEvidenceBeforeDisappearance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		ctx := t.Context()
		before := run.until("AllMembersServing")
		store := run.rec.Client
		must(t, store.Delete(ctx, before.EngineGroup))
		run.until("Retiring")
		pod := &corev1.Pod{}
		must(t, store.Get(ctx, client.ObjectKeyFromObject(run.pods[0]), pod))
		pod.Spec.Containers = []corev1.Container{{Name: "engine"}}
		must(t, store.Update(ctx, pod))
		pod.Status.Phase = corev1.PodFailed
		must(t, store.Status().Update(ctx, pod))
		if len(run.tick().State.Retirement.IsolatedPodUIDs) > 0 {
			t.Fatal("phase alone accepted as isolation")
		}
		must(t, store.Get(ctx, client.ObjectKeyFromObject(pod), pod))
		exit := &corev1.ContainerStateTerminated{ContainerID: pod.Status.ContainerStatuses[0].ContainerID, FinishedAt: metav1.Now()}
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: exit}
		must(t, store.Status().Update(ctx, pod))
		run.tick()
		must(t, store.Delete(ctx, pod))
		_, err := run.rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
		must(t, err)
		if !slices.Equal(run.read().State.Retirement.IsolatedPodUIDs, []types.UID{pod.UID}) {
			t.Fatal("lost proof of exit")
		}
	})
}
