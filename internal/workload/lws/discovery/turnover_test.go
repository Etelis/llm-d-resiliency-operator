// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func newGrowth(t *testing.T) *flow {
	t.Helper()
	run := newFlow(t)
	run.until("AllMembersServing")
	run.fail()
	run.until("ReplacingWorker")
	run.addStandby("new-pod")
	return run
}

func (run *flow) addStandby(uid types.UID) {
	run.t.Helper()
	worker := run.pods[3].DeepCopy()
	worker.UID = uid
	worker.ResourceVersion = ""
	worker.Status.ContainerStatuses[0].ContainerID = string(uid)
	must(run.t, run.rec.Client.Create(run.t.Context(), worker))
	run.standby = true
	run.instance[3] = ""
	run.pods[3] = worker
}

func TestStandbyDisappearsBeforeGrowth(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{r.Drain, r.ScaleUp} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				old := run.until(phase)
				if phase == r.Drain {
					run.tick()
				}
				must(t, run.rec.Client.Delete(t.Context(), run.pods[3]))
				if phase == r.ScaleUp {
					run.addStandby("another")
				}
				restored := run.until("ServiceVerified")
				if !meta.IsStatusConditionTrue(restored.Status.Conditions, "Available") || len(run.calls) != 6 ||
					len(restored.Status.Admitted) != 3 || restored.Status.GrowthClaim != "" {
					t.Fatal("failed to restore reduced group")
				}
				if phase == r.Drain {
					run.addStandby("another")
				}
				full := run.until("AllMembersServing")
				if full.Status.Admitted[3].Pod.UID != "another" || full.Status.LastCommandID == old.Status.Pending.ID {
					t.Fatal("lost worker or reused abandoned growth request")
				}
			})
		})
	}
}

func TestStandbyDisappearsAfterIssue(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.until(r.ScaleUp)
		issued := run.until("CommandIssued")
		must(t, run.rec.Client.Delete(t.Context(), run.pods[3]))
		run.addStandby("other")
		time.Sleep(10 * time.Minute)
		held := run.until("StandbyChanged")
		if len(run.calls) != 9 || held.Status.Pending.ID != issued.Status.Pending.ID || !held.Status.Pending.Issued ||
			held.Status.GrowthClaim != api.GrowthAdmitted || held.Status.RouteID != "" {
			t.Fatal("growth escaped an ambiguous outcome")
		}
	})
}

func TestLossDuringRestoration(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{r.Verify, r.Resume} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				checkpoint := run.until(phase)
				if phase == r.Resume {
					run.tick()
				}
				run.victim = 1
				run.state[1] = "dead"
				run.since = time.Now()
				reduced := run.until("ServiceVerified")
				if len(reduced.Status.Admitted) != 3 || reduced.Status.Excluded == nil || reduced.Status.Excluded.Slot != 1 ||
					reduced.Status.GrowthClaim != "" || checkpoint.Status.GrowthClaim != api.GrowthAdmitted || len(run.calls) != 16 {
					t.Fatal("new failure interrupted the transition back to reduced service")
				}
			})
		})
	}
}

func (run *flow) expireUnsent(phase string) {
	run.t.Helper()
	before := run.until(phase)
	time.Sleep(10 * time.Minute)
	renewed := run.tick()
	checkRenewal(run.t, before.Status.Pending, renewed.Status.Pending)
}

func checkRenewal(t *testing.T, before, after *api.Action) {
	t.Helper()
	if before == nil || after == nil || before.Issued || after.Issued || before.ID != after.ID ||
		!after.Deadline.After(before.Deadline.Time) {
		t.Fatal("unissued request expired or changed identity")
	}
}

func TestUnissuedCommandAfterManagerOutage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.expireUnsent(r.Pause)
		run.expireUnsent(r.ScaleDown)
		run.until("ReplacingWorker")
		run.addStandby("replacement")
		run.expireUnsent(r.ScaleUp)
		run.until("AllMembersServing")
		if len(run.calls) != 10 {
			t.Fatal("duplicate command after handoff")
		}
	})
}

func TestStandbyRestartsBeforeGrowth(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.until(r.ScaleUp)
		ctx := t.Context()
		pod := &corev1.Pod{}
		must(t, run.rec.Client.Get(ctx, client.ObjectKeyFromObject(run.pods[3]), pod))
		pod.Status.ContainerStatuses[0].ContainerID = "fresh-standby"
		pod.Status.ContainerStatuses[0].RestartCount++
		must(t, run.rec.Client.Status().Update(ctx, pod))
		serving := run.until("ServiceVerified")
		if len(serving.Status.Admitted) != 3 || len(run.calls) != 6 {
			t.Fatal("did not return to reduced service")
		}
		full := run.until("AllMembersServing")
		if full.Status.Admitted[3].ContainerID != "fresh-standby" {
			t.Fatal("stale launch identity")
		}
	})
}

func TestCompetingClaimBeforeDrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		claim := run.until(r.Reserve)
		if claim.Status.GrowthClaim != api.GrowthPending || claim.Status.Pending != nil || claim.Status.RouteID == "" {
			t.Fatal("provisional claim interrupted the reduced route")
		}
		release := run.occupy(claim)
		held := run.until("GrowthLimitReached")
		if held.Status.GrowthClaim != "" || held.Status.Pending != nil || held.Status.RouteID != claim.Status.RouteID {
			t.Fatal("failed to back out before planned disruption")
		}
		release()
		admitted := run.until(r.Drain)
		if admitted.Status.GrowthClaim != api.GrowthAdmitted || len(admitted.Status.Pending.Joining) != 1 {
			t.Fatal("drain and growth authorization must commit together")
		}
		full := run.until("AllMembersServing")
		if full.Status.GrowthClaim != "" || full.Status.RouteID == claim.Status.RouteID {
			t.Fatal("growth left a claim or reused a route")
		}
	})
}

func TestStandbyUnavailableBeforeFirstGateCloses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		drain := run.until(r.Drain)
		ctx := t.Context()
		pod := &corev1.Pod{}
		must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[3]), pod))
		original := pod.Status.DeepCopy()
		pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		must(t, run.rec.Client.Status().Update(ctx, pod))
		held := run.tick()
		if why(held, "Blocked") != "StandbyChanged" || !meta.IsStatusConditionTrue(held.Status.Conditions, "Available") ||
			held.Status.Pending == nil || held.Status.Pending.ID != drain.Status.Pending.ID || len(run.calls) != 6 {
			t.Fatal("lost verified service before the drain started")
		}
		for _, member := range held.Status.Admitted {
			peer := &corev1.Pod{}
			must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[member.Slot]), peer))
			if peer.Annotations[d.Ports] != "8200" {
				t.Fatal("closed a healthy survivor without a standby")
			}
		}
		pod.Status = *original
		must(t, run.rec.Client.Status().Update(ctx, pod))
		run.until("AllMembersServing")
	})
}
