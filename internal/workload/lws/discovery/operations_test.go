// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

// pool is one LWS replica with four Pods and its persisted checkpoint.
type pool struct {
	t      *testing.T
	src    *d.Source
	set    *unstructured.Unstructured
	ops    *d.Operations
	group  *r.Replica
	writes []string
}

func newPool(t *testing.T) *pool {
	t.Helper()
	src, _, set := setup(t)
	ctx := t.Context()
	must(t, src.Client.Get(ctx, client.ObjectKeyFromObject(set), set))
	must(t, unstructured.SetNestedField(set.Object, int64(4), "spec", "leaderWorkerTemplate", "size"))
	must(t, src.Client.Update(ctx, set))
	lead := leader(0)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name: lead.Name, UID: "workers", Namespace: "serving", OwnerReferences: owner(lead, "Pod", "v1"),
	}}
	must(t, src.Client.Create(ctx, lead))
	must(t, src.Client.Create(ctx, sts))
	for slot := 1; slot < 4; slot++ {
		must(t, src.Client.Create(ctx, follower(slot, "")))
	}
	p := &pool{t: t, src: src, set: set}
	p.group = &discover(t, src, set)[0]
	store, ok := src.Client.(client.WithWatch)
	if !ok {
		t.Fatal("watch client required")
	}
	p.ops = &d.Operations{Reader: store, Namespace: "serving", Client: interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			err := c.Patch(ctx, obj, patch, opts...)
			if err == nil {
				p.writes = append(p.writes, obj.GetName()+"="+obj.GetAnnotations()[d.Ports])
			}
			return err
		},
	})}
	return p
}

func follower(slot int, uid types.UID) *corev1.Pod {
	pod := leader(0)
	lead := pod.Name
	pod.Name = fmt.Sprintf("%s-%d", lead, slot)
	pod.UID = types.UID(pod.Name) + uid
	pod.Labels[d.IndexLabel] = strconv.Itoa(slot)
	pod.Annotations[d.Prefix+"leader-name"] = lead
	pod.OwnerReferences = owner(&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: lead, UID: "workers"}},
		"StatefulSet", "apps/v1")
	pod.Status.PodIP = fmt.Sprintf("10.1.1.%d", slot+1)
	pod.Status.ContainerStatuses[0].ContainerID = string(pod.UID)
	return pod
}

func (p *pool) pod(slot int) *corev1.Pod {
	p.t.Helper()
	pod := &corev1.Pod{}
	name := "deepseek-decode-0"
	if slot > 0 {
		name = fmt.Sprintf("%s-%d", name, slot)
	}
	must(p.t, p.src.Reader.Get(p.t.Context(), client.ObjectKey{Namespace: "serving", Name: name}, pod))
	return pod
}

func (p *pool) edit(slot int, change func(*corev1.Pod)) {
	p.t.Helper()
	pod := p.pod(slot)
	change(pod)
	status := pod.Status
	must(p.t, p.src.Client.Update(p.t.Context(), pod))
	pod.Status = status
	must(p.t, p.src.Client.Status().Update(p.t.Context(), pod))
}

func (p *pool) ports() []string {
	p.t.Helper()
	result := make([]string, 4)
	for i := range result {
		value, set := p.pod(i).Annotations[d.Ports]
		if !set {
			value = "absent"
		}
		result[i] = value
	}
	return result
}

func (p *pool) inspect() *r.Topology {
	p.t.Helper()
	view, err := p.src.Inspect(p.t.Context(), p.group)
	must(p.t, err)
	return view
}

// admit records the live processes, then persists a publication of them.
func (p *pool) admit(excluded int) {
	p.t.Helper()
	st := &p.group.State
	st.Admitted, st.Excluded = nil, nil
	endpoints := p.inspect().Target.Endpoints
	for i := range endpoints {
		member := endpoints[i].Member
		member.Port = 8000
		if i == excluded {
			st.Excluded = &member
			continue
		}
		st.Admitted = append(st.Admitted, member)
	}
	p.stage(r.Publish)
}

func (p *pool) stage(kind string) {
	p.t.Helper()
	p.group.State.Pending = &api.Action{Kind: kind, ID: kind, Issued: true}
	must(p.t, p.src.Client.Update(p.t.Context(), p.group.EngineGroup))
}

func (p *pool) publish() error {
	p.t.Helper()
	for range 8 {
		done, err := p.ops.Route(p.t.Context(), p.group, p.inspect(), true)
		if done || err != nil {
			return err
		}
	}
	p.t.Fatal("publish did not converge")
	return nil
}

func TestPublishClosesBeforeOpening(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	p.admit(2)
	p.group.State.Admitted[1].Port = 0
	p.edit(2, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
	view := p.inspect()
	for want := range 3 {
		if done, err := p.ops.Route(t.Context(), p.group, p.inspect(), true); done || err != nil || len(p.writes) != want+1 {
			t.Fatalf("write %d: %v %v %v", want, done, err, p.writes)
		}
	}
	if done, err := p.ops.Route(t.Context(), p.group, p.inspect(), true); !done || err != nil {
		t.Fatal(done, err)
	}
	// A headless participant stays closed and the removed worker goes first.
	want := []string{"deepseek-decode-0-2=", "deepseek-decode-0=8000", "deepseek-decode-0-3=8000"}
	if !slices.Equal(p.writes, want) || !slices.Equal(p.ports(), []string{"8000", "", "", "8000"}) {
		t.Fatalf("%v %v", p.writes, p.ports())
	}
	if _, err := p.ops.Route(t.Context(), p.group, view, true); err == nil || len(p.writes) != len(want) {
		t.Fatal("a stale topology rewrote a Pod", err)
	}
}

func TestPublishRefusesUnverifiedPods(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		change func(*corev1.Pod)
		expect error
		port   string
	}{
		"restarted": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].ContainerID, pod.Status.ContainerStatuses[0].RestartCount = "next", 1
		}, d.ErrChanging, ""},
		"exited": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ContainerID: string(pod.UID), FinishedAt: metav1.Now(),
			}}
		}, d.ErrChanging, ""},
		"foreign value":     {func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "9000" }, r.ErrOfferChanged, "9000"},
		"missing metadata":  {func(pod *corev1.Pod) { delete(pod.Annotations, d.Ports) }, d.ErrUnsafe, "absent"},
		"new address":       {func(pod *corev1.Pod) { pod.Status.PodIP = "10.1.1.9" }, d.ErrChanging, ""},
		"unrelated sidecar": {func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].Name = "other" }, d.ErrChanging, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPool(t)
			p.admit(-1)
			p.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
			p.edit(3, test.change)
			if err := p.publish(); !errors.Is(err, test.expect) {
				t.Fatalf("got %v, want %v", err, test.expect)
			}
			ports := p.ports()
			if ports[3] != test.port || errors.Is(test.expect, d.ErrChanging) && !slices.Equal(ports[:3], []string{"", "", ""}) {
				t.Fatalf("advertised an incomplete membership: %v", ports)
			}
		})
	}
}

func TestPublishLeavesReplacementAlone(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	p.admit(3)
	must(t, p.src.Client.Delete(t.Context(), p.pod(3)))
	must(t, p.publish())
	must(t, p.src.Client.Create(t.Context(), follower(3, "-next")))
	version := p.pod(3).ResourceVersion
	must(t, p.publish())
	if p.pod(3).ResourceVersion != version || !slices.Equal(p.ports(), []string{"8000", "8000", "8000", ""}) {
		t.Fatal("changed a Pod that was never admitted")
	}
	p.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
	view := p.inspect()
	if view.Target.Recover {
		t.Fatal("an unadmitted Pod is advertised")
	}
	view.Target.Recover = true
	if _, err := p.ops.Route(t.Context(), p.group, view, true); !errors.Is(err, r.ErrOfferChanged) || p.ports()[3] != "8000" {
		t.Fatal("overwrote another writer", err)
	}
}

func TestPublishAuthority(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*pool, *r.Topology){
		"unissued":     func(p *pool, _ *r.Topology) { p.group.State.Pending.Issued = false },
		"other action": func(p *pool, _ *r.Topology) { p.group.State.Pending.Kind = r.Command },
		"rollout":      func(_ *pool, view *r.Topology) { view.Stable = false },
		"observe":      func(_ *pool, view *r.Topology) { view.Target.Recover = false },
		"no leader":    func(p *pool, _ *r.Topology) { p.group.State.Admitted = p.group.State.Admitted[1:] },
		"overlap":      func(p *pool, _ *r.Topology) { p.group.State.Admitted[1].Slot = 0 },
		"bad port":     func(p *pool, _ *r.Topology) { p.group.State.Admitted[1].Port = 70000 },
		"checkpoint": func(p *pool, _ *r.Topology) {
			current := &api.EngineGroup{}
			must(p.t, p.src.Reader.Get(p.t.Context(), client.ObjectKeyFromObject(p.group), current))
			current.Labels["changed"] = "true"
			must(p.t, p.src.Client.Update(p.t.Context(), current))
		},
		"group replaced": func(p *pool, _ *r.Topology) { p.group.UID = "former" },
		"Pod replaced": func(p *pool, view *r.Topology) {
			p.group.State.Admitted[0].Pod.UID, view.Target.Endpoints[0].Member.Pod.UID = "former", "former"
		},
		"Pod changed": func(_ *pool, view *r.Topology) { view.Target.Endpoints[0].ResourceVersion = "stale" },
		"port changed": func(p *pool, view *r.Topology) {
			p.edit(0, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "9000" })
			view.Target.Endpoints[0].ResourceVersion = p.pod(0).ResourceVersion
		},
		"unknown process": func(p *pool, view *r.Topology) {
			p.group.State.Admitted[0].ContainerID, view.Target.Endpoints[0].Member.ContainerID = "", ""
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPool(t)
			p.admit(-1)
			view := p.inspect()
			change(p, view)
			if done, err := p.ops.Route(t.Context(), p.group, view, true); done || err == nil || len(p.writes) > 0 {
				t.Fatalf("unauthorized publish: %v %v %v", done, err, p.writes)
			}
		})
	}
}

// A former leader can hold an open that was authorized against a closed Pod.
// The new leader makes no write to a Pod that is already closed, so only the
// next pass can find and close the late open.
func TestLateOpenIsClosedOnNextPass(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	p.admit(-1)
	stale := p.inspect().Target.Endpoints[1]
	p.stage(r.Withdraw)
	if done, err := p.ops.Withdraw(t.Context(), p.group); !done || err != nil {
		t.Fatal(done, err)
	}
	late := p.pod(1)
	if late.ResourceVersion != stale.ResourceVersion {
		t.Fatal("closed Pod was rewritten")
	}
	late.Annotations[d.Ports] = "8000"
	must(t, p.src.Client.Update(t.Context(), late))
	if done, err := p.ops.Withdraw(t.Context(), p.group); done || err != nil {
		t.Fatal("late open was missed", done, err)
	}
	if done, err := p.ops.Withdraw(t.Context(), p.group); !done || err != nil || p.ports()[1] != "" {
		t.Fatal("late open survived", done, err)
	}
}

// IRO only ever wrote the recorded port, even on a Pod that lost its process.
func TestForeignPortIsNeverOverwritten(t *testing.T) {
	t.Parallel()
	for _, excluded := range []bool{true, false} {
		for _, foreign := range []string{"9000", "8000,9000", "absent"} {
			t.Run(fmt.Sprintf("%s excluded=%v", foreign, excluded), func(t *testing.T) {
				t.Parallel()
				run := newPool(t)
				slot := -1
				if excluded {
					slot = 3
				}
				run.admit(slot)
				run.edit(3, func(pod *corev1.Pod) {
					pod.Status.ContainerStatuses[0].ContainerID = "restarted"
					pod.Annotations[d.Ports] = foreign
					if foreign == "absent" {
						delete(pod.Annotations, d.Ports)
					}
				})
				view := run.inspect()
				view.Target.Recover = true
				if done, err := run.ops.Route(t.Context(), run.group, view, true); done || !errors.Is(err, r.ErrOfferChanged) {
					t.Fatal("publication", done, err)
				}
				run.stage(r.Withdraw)
				if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, r.ErrOfferChanged) {
					t.Fatal("withdrawal", done, err)
				}
				if len(run.writes) > 0 || run.ports()[3] != foreign {
					t.Fatal("overwrote another writer", run.writes, run.ports())
				}
			})
		}
	}
}

func TestWithdrawClosesEveryOwnedPod(t *testing.T) {
	t.Parallel()
	run := newPool(t)
	run.admit(3)
	must(t, run.publish())
	// Retirement interrupted the close of the excluded worker.
	run.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" })
	run.edit(1, func(pod *corev1.Pod) { pod.Status.ContainerStatuses[0].ContainerID = "restarted" })
	run.edit(2, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "9000" })
	must(t, run.src.Client.Delete(t.Context(), run.pod(0)))
	run.stage(r.Withdraw)
	if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, r.ErrOfferChanged) {
		t.Fatal("foreign port was hidden", done, err)
	}
	ports := []string{run.pod(1).Annotations[d.Ports], run.pod(2).Annotations[d.Ports], run.pod(3).Annotations[d.Ports]}
	if !slices.Equal(ports, []string{"", "9000", ""}) {
		t.Fatal("a missing or foreign peer blocked the close", ports)
	}
	next := follower(2, "-next")
	next.Annotations[d.Ports] = "8000"
	must(t, run.src.Client.Delete(t.Context(), run.pod(2)))
	must(t, run.src.Client.Create(t.Context(), next))
	version := run.pod(2).ResourceVersion
	if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, r.ErrOfferChanged) ||
		run.pod(2).ResourceVersion != version {
		t.Fatal("ignored or changed an advertised successor", done, err)
	}
	run.edit(2, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "" })
	if done, err := run.ops.Withdraw(t.Context(), run.group); !done || err != nil {
		t.Fatal("a closed successor blocked withdrawal", done, err)
	}
	run.edit(1, func(pod *corev1.Pod) { delete(pod.Annotations, d.Ports) })
	if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, r.ErrOfferChanged) {
		t.Fatal("an absent annotation serves every port", done, err)
	}
}

func TestWithdrawAuthority(t *testing.T) {
	t.Parallel()
	run := newPool(t)
	run.admit(-1)
	run.stage(r.Withdraw)
	run.group.State.Pending.Issued = false
	if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, d.ErrUnsafe) {
		t.Fatal("unissued withdrawal", done, err)
	}
	// A headless worker without the annotation is advertised on every port.
	run.group.State.Pending.Issued = true
	run.group.State.Admitted[3].Port = 0
	run.edit(3, func(pod *corev1.Pod) { delete(pod.Annotations, d.Ports) })
	if done, err := run.ops.Withdraw(t.Context(), run.group); done || !errors.Is(err, r.ErrOfferChanged) {
		t.Fatal("headless worker", done, err)
	}
}

func TestReplaceNeedsServingPeersAndClosedWorker(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*pool, *r.Topology){
		"":                  func(*pool, *r.Topology) {},
		"worker advertised": func(_ *pool, view *r.Topology) { view.Target.Endpoints[3].Ports = "8000" },
		"peer closed":       func(_ *pool, view *r.Topology) { view.Target.Endpoints[1].Ports = "" },
		"peer changed":      func(_ *pool, view *r.Topology) { view.Target.Endpoints[1].Member.ContainerID = "next" },
		"worker replaced":   func(_ *pool, view *r.Topology) { view.Target.Endpoints[3].Member.Pod.UID = "next" },
		"growth":            func(run *pool, _ *r.Topology) { run.group.State.GrowthClaim = api.GrowthPending },
		"unissued":          func(run *pool, _ *r.Topology) { run.group.State.Pending.Issued = false },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run := newPool(t)
			run.admit(3)
			must(t, run.publish())
			// A second restart in place discards the record of the original exit.
			run.edit(3, func(pod *corev1.Pod) {
				status := &pod.Status.ContainerStatuses[0]
				status.LastTerminationState.Terminated = exit("second", "Error")
				status.ContainerID, status.RestartCount = "third", 2
			})
			run.stage(r.Replace)
			view := run.inspect()
			victim := run.pod(3)
			change(run, view)
			requests := 0
			store, ok := run.src.Client.(client.WithWatch)
			if !ok {
				t.Fatal("watch client required")
			}
			run.ops.Client = interceptor.NewClient(store, interceptor.Funcs{SubResourceCreate: func(_ context.Context, _ client.Client,
				sub string, _, body client.Object, _ ...client.SubResourceCreateOption,
			) error {
				requests++
				req, ok := body.(*policyv1.Eviction)
				if !ok || sub != "eviction" || req.Name != victim.Name || *req.DeleteOptions.Preconditions.UID != victim.UID ||
					*req.DeleteOptions.Preconditions.ResourceVersion != victim.ResourceVersion {
					t.Errorf("unpinned eviction %+v", body)
				}
				return nil
			}})
			err := run.ops.Replace(t.Context(), run.group, view)
			if name == "" && (err != nil || requests != 1) || name != "" && (err == nil || requests != 0) {
				t.Fatalf("%d evictions, %v", requests, err)
			}
		})
	}
}

func TestPublicationDoesNotTrustStaleSuccess(t *testing.T) {
	t.Parallel()
	run := newPool(t)
	run.admit(-1)
	must(t, run.publish())
	view := run.inspect()
	run.edit(3, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "9000" })
	if done, err := run.ops.Route(t.Context(), run.group, view, true); done || !errors.Is(err, d.ErrChanging) {
		t.Fatalf("stale publication reported success: %v %v", done, err)
	}
}
