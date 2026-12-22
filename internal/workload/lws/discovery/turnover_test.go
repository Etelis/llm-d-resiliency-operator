// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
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
				if !meta.IsStatusConditionTrue(restored.State.Conditions, "Available") || len(run.calls) != 6 ||
					len(restored.State.Admitted) != 3 || restored.State.GrowthClaim != "" {
					t.Fatal("failed to restore reduced group")
				}
				if phase == r.Drain {
					run.addStandby("another")
				}
				full := run.until("AllMembersServing")
				if full.State.Admitted[3].Pod.UID != "another" || full.State.LastCommandID == old.State.Pending.ID {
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
		if len(run.calls) != 9 || held.State.Pending.ID != issued.State.Pending.ID || !held.State.Pending.Issued ||
			held.State.GrowthClaim != api.GrowthAdmitted || held.State.RouteID != "" {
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

				reduced := run.until("ServiceVerified")
				if len(reduced.State.Admitted) != 3 || reduced.State.Excluded == nil || reduced.State.Excluded.Slot != 1 ||
					reduced.State.GrowthClaim != "" || checkpoint.State.GrowthClaim != api.GrowthAdmitted || len(run.calls) != 16 {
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
	checkRenewal(run.t, before.State.Pending, renewed.State.Pending)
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
		if len(serving.State.Admitted) != 3 || len(run.calls) != 6 {
			t.Fatal("did not return to reduced service")
		}
		full := run.until("AllMembersServing")
		if full.State.Admitted[3].ContainerID != "fresh-standby" {
			t.Fatal("stale launch identity")
		}
	})
}

func TestCompetingClaimBeforeDrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		claim := run.until(r.Reserve)
		if claim.State.GrowthClaim != api.GrowthPending || claim.State.Pending != nil || claim.State.RouteID == "" {
			t.Fatal("provisional claim interrupted the reduced route")
		}
		release := run.occupy(claim)
		held := run.until("GrowthLimitReached")
		if held.State.GrowthClaim != "" || held.State.Pending != nil || held.State.RouteID != claim.State.RouteID {
			t.Fatal("failed to back out before planned disruption")
		}
		release()
		admitted := run.until(r.Drain)
		if admitted.State.GrowthClaim != api.GrowthAdmitted || len(admitted.State.Pending.Joining) != 1 {
			t.Fatal("drain and growth authorization must commit together")
		}
		full := run.until("AllMembersServing")
		if full.State.GrowthClaim != "" || full.State.RouteID == claim.State.RouteID {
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
		if why(held, "Blocked") != "StandbyChanged" || !meta.IsStatusConditionTrue(held.State.Conditions, "Available") ||
			held.State.Pending != nil || held.State.GrowthClaim != "" ||
			held.State.RouteID != drain.State.RouteID || len(run.calls) != 6 {
			t.Fatal("lost verified service before the drain started")
		}
		for _, member := range held.State.Admitted {
			peer := &corev1.Pod{}
			must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[member.Slot]), peer))
			if peer.Annotations[d.Ports] != "8200" {
				t.Fatal("closed a healthy survivor without a standby")
			}
		}
		pod.Status = *original
		pod.Status.ContainerStatuses[0].ContainerID = "replacement-container"
		pod.Status.ContainerStatuses[0].RestartCount++
		must(t, run.rec.Client.Status().Update(ctx, pod))
		growing := run.until(r.Drain)
		if growing.State.Pending.ID == drain.State.Pending.ID ||
			growing.State.Pending.Joining[0].ContainerID != "replacement-container" {
			t.Fatal("reused an abandoned drain")
		}
		run.until("AllMembersServing")
	})
}

func TestStandbyTurnoverDoesNotStrandGrowth(t *testing.T) {
	t.Parallel()
	for _, timing := range []string{"before", "release", "after", "partial"} {
		t.Run(timing, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				drain := run.until(r.Drain)
				ctx := t.Context()
				switch timing {
				case "partial":
					if staged := run.tick(); !staged.State.Pending.Issued {
						t.Fatal("missing durable drain authorization")
					}
					first := run.tick()
					leader := &corev1.Pod{}
					must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[0]), leader))
					if !first.State.Pending.Issued || meta.IsStatusConditionTrue(first.State.Conditions, "Available") ||
						leader.Annotations[d.Ports] != "" {
						t.Fatal("first gate write lacked durable authority")
					}
					time.Sleep(2 * time.Minute)
					renewed := run.tick().State.Pending
					if !renewed.Issued || renewed.ID != first.State.Pending.ID || !renewed.Deadline.After(first.State.Pending.Deadline.Time) {
						t.Fatal("renewal forgot a possible gate write")
					}
				default:
					store := run.rec.Client
					run.interceptStatus(timing, func() {
						// A new leader sees the replacement before this writer commits.
						run.rec.Client = store
						must(t, store.Delete(t.Context(), run.pods[3]))
						run.addStandby("different")
						if released := run.tick(); released.State.GrowthClaim != "" || released.State.Pending != nil {
							t.Fatal("competing release did not commit")
						}
					})
					time.Sleep(time.Second)
					_, err := run.rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
					if timing == "release" && !apierrors.IsConflict(err) || timing != "release" && !errors.Is(err, errInterrupted) {
						t.Fatalf("missed status write boundary: %v", err)
					}
					run.rec.Client = store
					first := &corev1.Pod{}
					must(t, store.Get(ctx, client.ObjectKeyFromObject(run.pods[0]), first))
					if first.Annotations[d.Ports] != "8200" {
						t.Fatal("patched before confirming the write")
					}
				}
				if timing != "release" {
					must(t, run.rec.Client.Delete(ctx, run.pods[3]))
					run.addStandby("different")
				}
				var after *r.Replica
				if timing == "release" {
					after = run.read()
				} else {
					after = run.tick()
				}
				if timing == "before" || timing == "release" {
					if after.State.GrowthClaim != "" || after.State.Pending != nil || after.State.RouteID != drain.State.RouteID ||
						!meta.IsStatusConditionTrue(after.State.Conditions, "Available") {
						t.Fatal("unused claim blocked other growth")
					}
				} else {
					if after.State.GrowthClaim != api.GrowthAdmitted || after.State.Pending == nil {
						t.Fatal("released while a gate write could land")
					}
					restored := run.until("ServiceVerified")
					if restored.State.RouteID == drain.State.RouteID || restored.State.GrowthClaim != "" || len(run.calls) != 6 {
						t.Fatal("abandoned drain was not fenced")
					}
				}
				full := run.until("AllMembersServing")
				if full.State.Admitted[3].Pod.UID != "different" || len(run.calls) != 10 {
					t.Fatal("stale standby or repeated command")
				}
			})
		})
	}
}

func TestUnresponsiveStandbyDuringGrowth(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"planned", "closing", "recreated", "unscheduled", "unsent", "issued"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				claim := run.until(r.Drain)
				switch phase {
				case "planned":
					if !meta.IsStatusConditionTrue(claim.State.Conditions, "Available") {
						t.Fatal("reported an outage before the first gate write was authorized")
					}
				case "unsent", "issued":
					run.until(r.ScaleUp)
					if phase == "issued" {
						run.until("CommandIssued")
					}
				default:
					run.tick()
				}
				if phase == "recreated" || phase == "unscheduled" {
					must(t, run.rec.Client.Delete(t.Context(), run.pods[3]))
					run.addStandby("successor")
				}
				run.starting = true
				if phase == "unscheduled" {
					pod := run.pods[3]
					pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
					must(t, run.rec.Client.Status().Update(t.Context(), pod))
				}
				if phase == "issued" {
					time.Sleep(10 * time.Minute)
					st := run.tick().State
					if st.Pending == nil || !st.Pending.Issued || st.GrowthClaim != api.GrowthAdmitted || st.RouteID != "" ||
						len(run.calls) != 9 {
						t.Fatal("ambiguous growth escaped the closed route")
					}
					return
				}
				why := "ServiceVerified"
				if phase == "planned" {
					why = "StandbyChanged"
				}
				served := run.until(why)
				if !meta.IsStatusConditionTrue(served.State.Conditions, "Available") || served.State.GrowthClaim != "" ||
					served.State.Pending != nil || served.State.RouteID == "" || len(run.calls) != 6 ||
					(served.State.RouteID == claim.State.RouteID) != (phase == "planned") {
					t.Fatal("did not recover the verified survivors")
				}
				if phase == "unscheduled" {
					return
				}
				run.starting = false
				run.until("AllMembersServing")
			})
		})
	}
}

func TestUnstartedReplacementDuringShrink(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{r.Drain, r.Pause, r.ScaleDown} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				before := run.until(phase)
				lost := before.State.Admitted[3]
				must(t, run.rec.Client.Delete(t.Context(), run.pods[3]))
				run.addStandby("unstarted")
				run.starting = true
				run.gateOpen = true
				calls := len(run.calls)
				waiting := run.until("AwaitingDrain")
				if len(run.calls) != calls || meta.IsStatusConditionTrue(waiting.State.Conditions, "Available") {
					t.Fatal("advanced past an open replacement gate")
				}
				run.gateOpen = false
				small := run.until("ReplacingWorker")
				if len(run.calls) != 6 || len(small.State.Admitted) != 3 || small.State.Excluded == nil || *small.State.Excluded != lost ||
					!meta.IsStatusConditionTrue(small.State.Conditions, "Available") ||
					small.State.RouteID == "" || small.State.GrowthClaim != "" {
					t.Fatal("unstarted worker interrupted verified survivors or joined early")
				}
				worker := &corev1.Pod{}
				must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(run.pods[3]), worker))
				if worker.UID != "unstarted" || worker.Annotations[d.Ports] != "" || worker.Annotations[d.GateID] != "" {
					t.Fatal("modified the unopened replacement")
				}
				run.starting = false
				full := run.until("AllMembersServing")
				if full.State.Admitted[3].Pod.UID != "unstarted" || len(run.calls) != 10 {
					t.Fatal("failed to grow with the verified standby")
				}
			})
		})
	}
}

func TestForeignStandbyStampStopsBeforeFirstClose(t *testing.T) {
	t.Parallel()
	for _, stamp := range []string{"malformed", "closed/other/hold/new-pod", "closed/group/hold/other"} {
		t.Run(stamp, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newGrowth(t)
				drain := run.until(r.Drain)
				ctx := t.Context()
				worker := run.pods[3]
				worker.Annotations[d.GateID] = stamp
				must(t, run.rec.Client.Update(ctx, worker))
				held := run.tick()
				if why(held, "Blocked") != "RoutingChanged" || held.State.Pending.Issued {
					t.Fatal("foreign standby stamp authorized a planned close")
				}
				leader := &corev1.Pod{}
				must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[0]), leader))
				if leader.Annotations[d.Ports] != "8200" || held.State.RouteID != drain.State.RouteID {
					t.Fatal("closed the leader before checking the standby")
				}
				delete(worker.Annotations, d.GateID)
				must(t, run.rec.Client.Update(ctx, worker))
				run.until("AllMembersServing")
			})
		})
	}
}
