// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	eg "github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

// nativeEngine drops a confirmed lost worker without a command.
type nativeEngine struct {
	silent  map[int]bool
	replace bool
}

func (engine *nativeEngine) Observe(_ context.Context, target *r.Target) *r.Snapshot {
	snap := &r.Snapshot{Expected: len(target.Endpoints)}
	for i := range target.Endpoints {
		ep := &target.Endpoints[i]
		sample := r.Sample{Member: ep.Member, State: r.Serving}
		switch {
		case ep.Terminal:
			sample.State = r.Terminal
		case ep.Absent || ep.IP == "":
			sample.State = r.Missing
		case engine.silent[i]:
			sample.State = r.Unknown
		}
		snap.Samples = append(snap.Samples, sample)
	}
	return snap
}

func (engine *nativeEngine) Plan(in r.Input) r.Decision {
	plan := r.Decision{Kind: r.Ready, Reason: "Serving", State: `{"version":1}`}
	for i := range in.Snapshot.Samples {
		sample := &in.Snapshot.Samples[i]
		member := sample.Member
		if lost := in.State.Excluded; lost != nil && lost.Slot == member.Slot {
			plan.Excluded = lost.DeepCopy()
			continue
		}
		if sample.State == r.Terminal && in.Confirmed && plan.Excluded == nil {
			for j := range in.State.Admitted {
				if in.State.Admitted[j].Slot == member.Slot {
					plan.Excluded = in.State.Admitted[j].DeepCopy()
				}
			}
			continue
		}
		if sample.State != r.Serving {
			return r.Decision{Kind: r.Wait, Reason: "MemberUnreadable"}
		}
		member.Port = 8000
		plan.Admitted = append(plan.Admitted, member)
	}
	if engine.replace && in.State.Excluded != nil && in.Target.Endpoints[in.State.Excluded.Slot].Ports == "" {
		return r.Decision{Kind: r.Replace, Reason: "ReplaceWorker"}
	}
	return plan
}

func (*nativeEngine) Dispatch(context.Context, r.Input) error {
	return errors.New("unexpected command")
}
func (*nativeEngine) Verify(context.Context, r.Input, []api.Member) error { return nil }

type lifecycle struct {
	*pool
	engine *nativeEngine
	rec    *eg.Reconciler
	req    ctrl.Request
}

func newLifecycle(t *testing.T) *lifecycle {
	t.Helper()
	run := &lifecycle{pool: newPool(t), engine: &nativeEngine{silent: map[int]bool{}}}
	run.changeSet(func(set *unstructured.Unstructured) {
		set.SetOwnerReferences(nil)
		set.SetLabels(nil)
		set.SetAnnotations(map[string]string{
			d.ModeKey: api.Recover, d.RoleKey: "decode", d.ModelKey: "model", r.EngineAnnotation: "vllm",
		})
		for _, path := range [][]string{{"spec", "replicas"}, {"status", "replicas"}, {"status", "updatedReplicas"}} {
			must(t, unstructured.SetNestedField(set.Object, int64(1), path...))
		}
	})
	// The fixture enrolled this LWS through its parent.
	must(t, run.src.Client.Delete(t.Context(), run.group.LWSRecovery))
	group := &api.LWSRecovery{}
	run.req = ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run.set)}
	if err := run.src.Client.Get(t.Context(), run.req.NamespacedName, group); err == nil {
		group.Finalizers = nil
		must(t, run.src.Client.Update(t.Context(), group))
	}
	must(t, run.src.Client.Create(t.Context(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: "serving"},
	}))
	run.rec = &eg.Reconciler{
		Client: run.src.Client, Reader: run.src.Reader, Namespace: "serving", Discovery: run.src,
		Disruption: run.src.policy(), Ops: run.ops,
		Engines: map[string]r.Plugin{"vllm": run.engine}, Timeout: 5 * time.Second, Enabled: true,
	}
	return run
}

func (run *lifecycle) changeSet(change func(*unstructured.Unstructured)) {
	run.t.Helper()
	must(run.t, run.src.Client.Get(run.t.Context(), client.ObjectKeyFromObject(run.set), run.set))
	change(run.set)
	must(run.t, run.src.Client.Update(run.t.Context(), run.set))
}

func (run *lifecycle) read() *api.LWSRecovery {
	run.t.Helper()
	group := &api.LWSRecovery{}
	must(run.t, run.src.Reader.Get(run.t.Context(), run.req.NamespacedName, group))
	return group
}

func (run *lifecycle) tick(count int) *api.LWSRecovery {
	run.t.Helper()
	for range count {
		time.Sleep(5 * time.Second)
		_, err := run.rec.Reconcile(run.t.Context(), run.req)
		must(run.t, err)
	}
	return run.read()
}

func (run *lifecycle) expect(ports ...string) {
	run.t.Helper()
	if got := run.ports(); !slices.Equal(got, ports) {
		run.t.Fatalf("ports %v, want %v, status %+v", got, ports, run.read().Status)
	}
}

func (run *lifecycle) serve() *api.LWSRecovery {
	run.t.Helper()
	group := run.tick(8)
	run.expect("8000", "8000", "8000", "8000")
	if !meta.IsStatusConditionTrue(group.Status.Conditions, "FullCapacity") {
		run.t.Fatalf("%+v", group.Status)
	}
	return group
}

func (run *lifecycle) lose(slot int) {
	run.t.Helper()
	run.edit(slot, func(pod *corev1.Pod) {
		status := &pod.Status.ContainerStatuses[0]
		status.State = corev1.ContainerState{Terminated: exit(status.ContainerID, "Error")}
	})
}

func blocked(group *api.LWSRecovery) string {
	if len(group.Status.Replicas) == 0 {
		return ""
	}
	if c := meta.FindStatusCondition(group.Status.Replicas[0].Conditions, "Blocked"); c != nil {
		return c.Reason
	}
	return ""
}

func TestOnlyConfirmedExitChangesMembership(t *testing.T) {
	for name, fault := range map[string]func(*lifecycle){
		"timeout": func(run *lifecycle) { run.engine.silent[3] = true },
		"not ready": func(run *lifecycle) {
			run.engine.silent[3] = true
			run.edit(3, func(pod *corev1.Pod) {
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
			})
		},
		"missing": func(run *lifecycle) { must(run.t, run.src.Client.Delete(run.t.Context(), run.pod(3))) },
		"replaced": func(run *lifecycle) {
			must(run.t, run.src.Client.Delete(run.t.Context(), run.pod(3)))
			must(run.t, run.src.Client.Create(run.t.Context(), follower(3, "-next")))
		},
		"exit": func(run *lifecycle) { run.lose(3) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				run.serve()
				before := len(run.writes)
				fault(run)
				group := run.tick(20)
				row := &group.Status.Replicas[0]
				if name == "exit" {
					run.expect("8000", "8000", "8000", "")
					if len(row.Admitted) != 3 || row.Excluded == nil || !meta.IsStatusConditionTrue(row.Conditions, "Available") {
						t.Fatalf("%+v", row)
					}
					return
				}
				if len(run.writes) != before || len(row.Admitted) != 4 || row.Excluded != nil ||
					meta.IsStatusConditionTrue(row.Conditions, "FullCapacity") {
					t.Fatalf("changed membership without an exit: %v %+v", run.writes[before:], row)
				}
			})
		})
	}
}

func TestReplacementStaysClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		run.serve()
		run.lose(3)
		run.tick(8)
		must(t, run.src.Client.Delete(t.Context(), run.pod(3)))
		must(t, run.src.Client.Create(t.Context(), follower(3, "-next")))
		version := run.pod(3).ResourceVersion
		run.tick(20)
		run.expect("8000", "8000", "8000", "")
		if run.pod(3).ResourceVersion != version {
			t.Fatal("wrote to a Pod that never joined")
		}
	})
}

func TestLeaderReplacementFencesOldWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		first := run.serve().Status.Replicas[0]
		store, ctx := run.src.Client, t.Context()
		next := leader(0)
		next.UID = "replacement-leader"
		must(t, store.Delete(ctx, run.pod(0)))
		must(t, store.Create(ctx, next))
		version := run.pod(0).ResourceVersion
		row := run.tick(6).Status.Replicas[0]
		if row.LeaderPodUID != first.LeaderPodUID || row.Retirement == nil || run.pod(0).ResourceVersion != version {
			t.Fatalf("reused the checkpoint or touched the new leader: %+v", row)
		}
		run.expect("", "", "", "")
		for slot := 1; slot < 4; slot++ {
			must(t, store.Delete(ctx, run.pod(slot)))
		}
		held := run.tick(3)
		if held.Status.Replicas[0].Retirement == nil {
			t.Fatal("a replacement UID was treated as process exit")
		}
		run.attest(held)
		for slot := 1; slot < 4; slot++ {
			must(t, store.Create(ctx, follower(slot, "-next")))
		}
		fresh := run.tick(1).Status.Replicas
		if len(fresh) > 0 && (fresh[0].LeaderPodUID != next.UID && fresh[0].Retirement == nil) {
			t.Fatalf("new leader inherited the old checkpoint: %+v", fresh)
		}
	})
}

func (run *lifecycle) attest(group *api.LWSRecovery) {
	run.t.Helper()
	row := &group.Status.Replicas[0]
	for i := range row.Admitted {
		row.Retirement.IsolatedPodUIDs = append(row.Retirement.IsolatedPodUIDs, row.Admitted[i].Pod.UID)
	}
	must(run.t, run.src.Client.Status().Update(run.t.Context(), group))
}

func TestDeleteWhileOwnerLive(t *testing.T) {
	for _, stage := range []string{"serving", "missing settings", "disabled", "open excluded worker"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				group := run.serve()
				switch stage {
				case "disabled":
					run.rec.Enabled = false
				case "missing settings":
					must(t, run.src.Client.Delete(t.Context(), &corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: "serving"},
					}))
				case "open excluded worker":
					run.lose(3)
					group = run.tick(8)
					run.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
				}
				must(t, run.src.Client.Delete(t.Context(), group))
				held := run.tick(3)
				if stage == "open excluded worker" {
					run.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
					run.attest(held)
					held = run.tick(3)
				}
				run.expect("", "", "", "")
				if !slices.Contains(held.Finalizers, api.Finalizer) || held.Status.AvailableReplicas != 0 {
					t.Fatalf("%+v", held.Status)
				}
			})
		})
	}
}

func TestTerminalEvidenceBeforeDisappearance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		group := run.serve()
		must(t, run.src.Client.Delete(t.Context(), group))
		run.tick(3)
		run.edit(0, func(pod *corev1.Pod) {
			pod.Spec.Containers = []corev1.Container{{Name: "engine"}}
			pod.Status.Phase = corev1.PodFailed
		})
		if len(run.tick(1).Status.Replicas[0].Retirement.IsolatedPodUIDs) > 0 {
			t.Fatal("phase alone accepted as isolation")
		}
		run.lose(0)
		run.tick(1)
		uid := run.pod(0).UID
		must(t, run.src.Client.Delete(t.Context(), run.pod(0)))
		if !slices.Equal(run.tick(1).Status.Replicas[0].Retirement.IsolatedPodUIDs, []types.UID{uid}) {
			t.Fatal("lost proof of exit")
		}
	})
}

func TestScalingPreservesVerifiedService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		initial := run.serve().Status.Replicas[0]
		run.changeSet(func(set *unstructured.Unstructured) {
			must(t, unstructured.SetNestedField(set.Object, int64(3), "spec", "replicas"))
		})
		time.Sleep(2 * time.Minute)
		group := run.tick(3)
		run.expect("8000", "8000", "8000", "8000")
		if !meta.IsStatusConditionTrue(group.Status.Conditions, "Available") ||
			!meta.IsStatusConditionFalse(group.Status.Conditions, "FullCapacity") {
			t.Fatalf("scale-out hid a serving replica: %+v", group.Status.Conditions)
		}
		row := group.Status.Replicas[0]
		if row.VerifiedAt == nil || !row.VerifiedAt.After(initial.VerifiedAt.Time) || row.Pending != nil {
			t.Fatal("inherited stale health or staged a write during scaling")
		}
		run.engine.silent[1] = true
		if run.tick(1).Status.Replicas[0].VerifiedAt != nil {
			t.Fatal("retained health after a failed observation")
		}
		run.engine.silent[1] = false
		run.edit(2, func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].ContainerID = "changed"
		})
		changed := run.tick(2).Status.Replicas[0]
		if changed.VerifiedAt != nil || changed.Pending != nil || !slices.Equal(changed.Admitted, initial.Admitted) {
			t.Fatal("accepted a changed identity during scaling")
		}
		run.expect("8000", "8000", "8000", "8000")
	})
}

func TestUnsettledLossWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		run.serve()
		run.changeSet(func(set *unstructured.Unstructured) {
			must(t, unstructured.SetNestedField(set.Object, int64(3), "spec", "replicas"))
		})
		run.lose(3)
		if row := run.tick(8).Status.Replicas[0]; row.Excluded != nil || row.Pending != nil {
			t.Fatalf("%+v", row)
		}
		run.changeSet(func(set *unstructured.Unstructured) {
			for _, key := range []string{"replicas", "updatedReplicas"} {
				must(t, unstructured.SetNestedField(set.Object, int64(3), "status", key))
			}
		})
		run.tick(8)
		run.expect("8000", "8000", "8000", "")
	})
}

func TestRollingUpdateStartsNewRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		run.changeSet(func(set *unstructured.Unstructured) {
			must(t, unstructured.SetNestedField(set.Object, int64(2), "spec", "replicas"))
			must(t, unstructured.SetNestedField(set.Object, int64(2), "status", "replicas"))
		})
		run.edit(0, func(pod *corev1.Pod) { pod.Labels[appsv1.StatefulSetRevisionLabel] = "leaders-new" })
		for _, step := range []struct {
			observed           int64
			replicas           int32
			revision, template string
			settled            bool
		}{
			{1, 2, "leaders-new", "v2", false},
			{2, 2, "leaders-old", "v2", false},
			{2, 3, "leaders-new", "v2", false},
			{2, 2, "leaders-new", "v3", false},
			{2, 2, "leaders-new", "v2", true},
		} {
			sts := &appsv1.StatefulSet{}
			must(t, run.src.Client.Get(t.Context(), run.req.NamespacedName, sts))
			sts.Generation, sts.Spec.Replicas = 2, &step.replicas
			sts.Spec.Template.Labels = map[string]string{d.RevisionLabel: step.template}
			must(t, run.src.Client.Update(t.Context(), sts))
			sts.Status.ObservedGeneration, sts.Status.UpdateRevision = step.observed, step.revision
			must(t, run.src.Client.Status().Update(t.Context(), sts))
			run.tick(8)
			if step.settled {
				run.expect("8000", "8000", "8000", "8000")
			} else {
				run.expect("", "", "", "")
			}
		}
	})
}

func TestUnsupportedWorkloadReceivesNoWrites(t *testing.T) {
	for name, change := range map[string]func(*unstructured.Unstructured) error{
		"RecoveryUnsupported": func(set *unstructured.Unstructured) error {
			return unstructured.SetNestedField(set.Object, "RecreateGroupOnPodRestart", "spec", "leaderWorkerTemplate", "restartPolicy")
		},
		"UnknownEngine": func(set *unstructured.Unstructured) error {
			return unstructured.SetNestedField(set.Object, "other", "metadata", "annotations", r.EngineAnnotation)
		},
		"ObserveOnly": func(set *unstructured.Unstructured) error {
			return unstructured.SetNestedField(set.Object, api.Observe, "metadata", "annotations", d.ModeKey)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				run.changeSet(func(set *unstructured.Unstructured) { must(t, change(set)) })
				if group := run.tick(8); blocked(group) != name || len(run.writes) > 0 {
					t.Fatalf("%s %v", blocked(group), run.writes)
				}
			})
		})
	}
}

func TestEvictionDenied(t *testing.T) {
	for _, reason := range []string{"EvictionDeferred", "EvictionForbidden"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				run.serve()
				run.lose(3)
				run.tick(8)
				store, ok := run.src.Client.(client.WithWatch)
				if !ok {
					t.Fatal("watch client required")
				}
				victim := run.pod(3)
				var attempts []time.Time
				run.ops.Client = interceptor.NewClient(store, interceptor.Funcs{
					Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
						t.Error("direct deletion bypassed the disruption budget")
						return nil
					},
					SubResourceCreate: func(_ context.Context, _ client.Client, name string, pod, body client.Object,
						_ ...client.SubResourceCreateOption,
					) error {
						req, ok := body.(*policyv1.Eviction)
						if !ok || name != "eviction" || pod.GetName() != victim.Name ||
							*req.DeleteOptions.Preconditions.UID != victim.UID {
							t.Error("unexpected eviction")
						}
						attempts = append(attempts, time.Now())
						if reason == "EvictionForbidden" {
							return apierrors.NewForbidden(schema.GroupResource{Resource: "pods/eviction"}, pod.GetName(), d.ErrUnsafe)
						}
						return apierrors.NewTooManyRequests("disruption budget", 12)
					},
				})
				run.engine.replace = true
				for len(attempts) == 0 {
					run.tick(1)
				}
				group := run.read()
				if blocked(group) != reason || !meta.IsStatusConditionTrue(group.Status.Conditions, "Available") {
					t.Fatalf("refusal lost service: %s %+v", blocked(group), group.Status.Conditions)
				}
				run.tick(6)
				if len(attempts) < 2 || attempts[1].Sub(attempts[0]) < 5*time.Second {
					t.Fatal("no backoff or retry", attempts)
				}
				run.expect("8000", "8000", "8000", "")
			})
		})
	}
}

func TestEnrollmentLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newLifecycle(t)
		run.edit(1, func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].ContainerID = strings.Repeat("<", 50) })
		if group := run.tick(4); len(group.Status.Replicas[0].Admitted) > 0 || len(run.writes) > 0 {
			t.Fatalf("oversized member identity reached the checkpoint: %+v", group.Status)
		}
		must(t, run.src.Client.Delete(t.Context(), run.pod(0)))
		next := leader(0)
		next.UID = types.UID(strings.Repeat("x", 65))
		must(t, run.src.Client.Create(t.Context(), next))
		run.tick(2)
		if group := run.tick(1); len(group.Status.Replicas) != 0 ||
			!meta.IsStatusConditionTrue(group.Status.Conditions, "EnrollmentLimited") {
			t.Fatalf("unbounded binding accepted: %+v", group.Status)
		}
	})
}

func restartProcess(pod *corev1.Pod, twice bool) {
	status := &pod.Status.ContainerStatuses[0]
	prior := status.ContainerID
	if twice {
		prior = "intermediate"
		status.RestartCount++
	}
	status.LastTerminationState.Terminated = exit(prior, "Error")
	status.RestartCount++
	status.ContainerID = "successor"
}

func TestRestartWithdrawsOnlyInheritedOffer(t *testing.T) {
	for _, scenario := range []string{"leader", "worker", "twice", "foreign", "observe", "disabled", "same-id", "missing-id"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				before := run.serve().Status.Replicas[0]
				writes := len(run.writes)
				slot := 3
				if scenario == "leader" {
					slot = 0
				}
				want := []string{"8000", "8000", "8000", "8000"}
				run.edit(slot, func(pod *corev1.Pod) {
					restartProcess(pod, scenario == "twice")
					switch scenario {
					case "foreign":
						pod.Annotations[d.Ports], want[slot] = "9000", "9000"
					case "same-id":
						pod.Status.ContainerStatuses[0].ContainerID = before.Admitted[slot].ContainerID
					case "missing-id":
						pod.Status.ContainerStatuses[0].ContainerID = ""
					}
				})
				switch scenario {
				case "observe":
					run.changeSet(func(set *unstructured.Unstructured) {
						annotations := set.GetAnnotations()
						annotations[d.ModeKey] = api.Observe
						set.SetAnnotations(annotations)
					})
				case "disabled":
					run.rec.Enabled = false
				case "leader", "worker", "twice":
					want[slot] = ""
					writes++
				}
				row := run.tick(4).Status.Replicas[0]
				run.expect(want...)
				if len(run.writes) != writes || !slices.Equal(row.Admitted, before.Admitted) || row.Excluded != nil ||
					row.Pending != nil || row.VerifiedAt != nil || row.GrowthClaim != "" || row.IncidentDeadline != nil {
					t.Fatalf("restart changed more than the recorded offer: %+v, %v", row, run.writes)
				}
			})
		})
	}
}

func TestInheritedOfferNeedsLiveCheckpointAndPod(t *testing.T) {
	for _, scenario := range []string{"checkpoint", "pod", "value", "uid", "unrecorded"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newLifecycle(t)
				group := run.serve()
				replica := &r.Replica{LWSRecovery: group, State: group.Status.Replicas[0]}
				run.edit(3, func(pod *corev1.Pod) { restartProcess(pod, false) })
				view, err := run.src.Replica(t.Context(), replica)
				must(t, err)
				before := len(run.writes)
				switch scenario {
				case "checkpoint":
					newer := group.DeepCopy()
					newer.Labels["updated"] = "true"
					must(t, run.src.Client.Update(t.Context(), newer))
				case "pod":
					run.edit(3, func(pod *corev1.Pod) { pod.Labels["updated"] = "true" })
				case "value":
					run.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "9000" })
					view.Target.Endpoints[3].ResourceVersion = run.pod(3).ResourceVersion
				case "uid":
					must(t, run.src.Client.Delete(t.Context(), run.pod(3)))
					next := follower(3, "-new")
					next.Annotations[d.Ports] = "8000"
					must(t, run.src.Client.Create(t.Context(), next))
					view.Target.Endpoints[3].ResourceVersion = run.pod(3).ResourceVersion
				case "unrecorded":
					replica.State.Admitted[3].ContainerID = "unrecorded"
				}
				if done, err := run.ops.Route(t.Context(), replica, view, false); done || err == nil || len(run.writes) != before {
					t.Fatal("stale authorization closed an offer")
				}
			})
		})
	}
}

type reassignedPort struct {
	*nativeEngine
	port int32
}

func (engine *reassignedPort) Plan(in r.Input) r.Decision {
	decision := engine.nativeEngine.Plan(in)
	if decision.Kind == r.Ready {
		decision.Admitted[1].Port = engine.port
	}
	return decision
}

func TestRetirementKeepsOriginalPortAfterUnsupportedChange(t *testing.T) {
	for _, port := range []int32{0, 9000} {
		synctest.Test(t, func(t *testing.T) {
			run := newLifecycle(t)
			initial := run.serve().Status.Replicas[0]
			run.rec.Engines["vllm"] = &reassignedPort{nativeEngine: run.engine, port: port}
			group := run.tick(2)
			row := group.Status.Replicas[0]
			if !slices.Equal(row.Admitted, initial.Admitted) || row.VerifiedAt != nil || row.Pending != nil {
				t.Fatalf("unsupported port %d replaced the durable offer", port)
			}
			run.expect("8000", "8000", "8000", "8000")
			must(t, run.src.Client.Delete(t.Context(), group))
			run.tick(3)
			run.expect("", "", "", "")
		})
	}
}
