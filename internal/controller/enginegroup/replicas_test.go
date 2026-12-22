// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	eg "github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type pair struct {
	r.Driver
	eg.Traffic
	store   client.Client
	rec     *eg.Reconciler
	key     client.ObjectKey
	targets [2]r.Target
	samples [2]r.Snapshot
	calls   [2]atomic.Int32
	fail    string
	writes  atomic.Int32
}

func newPair(t *testing.T, phase string) *pair {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	test := &pair{key: client.ObjectKey{Name: "decode", Namespace: "serving"}}
	group := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{
		Name: test.key.Name, Namespace: test.key.Namespace, UID: "group",
		Finalizers: []string{api.Finalizer},
	}, Spec: api.GroupSpec{Set: api.Ref{UID: "set"}}}
	for idx := range int32(2) {
		suffix := strconv.Itoa(int(idx))
		members := []api.Member{
			{Pod: api.Ref{Name: "leader" + suffix, UID: types.UID("leader" + suffix)}, ContainerID: "c", Instance: "a"},
			{Pod: api.Ref{Name: "worker" + suffix, UID: types.UID("worker" + suffix)}, ContainerID: "d", Instance: "b", Slot: 1},
		}
		row := api.ReplicaStatus{ReplicaBinding: api.ReplicaBinding{
			GroupIndex: intstr.FromInt32(idx), GroupKey: suffix,
			LeaderPodUID: members[0].Pod.UID, LeaderPodName: members[0].Pod.Name, Size: 2,
		}, Admitted: members, RouteID: "route" + suffix}
		test.targets[idx] = r.Target{Model: "test", Recover: true, Endpoints: []r.Endpoint{{Member: members[0]}, {Member: members[1]}}}
		test.samples[idx] = r.Snapshot{Expected: 2, Samples: []r.Sample{
			{Member: members[0], State: r.Serving, LayoutVerified: true}, {Member: members[1], State: r.Terminal, LayoutVerified: true},
		}}
		switch phase {
		case r.Pause:
			row.RouteID, row.DrainID = "", "drain"
			row.Pending = &api.Action{
				Kind: r.Pause, ID: "pause" + suffix, Removing: 1, Participants: []int32{0},
				StartedAt: metav1.NewMicroTime(time.Now().Add(-time.Second)), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
			}
		case r.Reserve:
			row.Excluded = &members[1]
			row.Admitted = members[:1]
			standby := api.Member{Pod: api.Ref{Name: "standby" + suffix, UID: types.UID("standby" + suffix)}, ContainerID: "new", Slot: 1}
			test.samples[idx].Samples[1] = r.Sample{Member: standby, State: r.Standby, LayoutVerified: true}
			test.targets[idx].Endpoints[1].Member = standby
		}
		group.Status.Replicas = append(group.Status.Replicas, row)
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: test.key.Namespace, Name: r.ConfigName, UID: "cm"}}
	test.store = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(group).WithObjects(group, cm).
		WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, reader client.WithWatch,
			list client.ObjectList, opts ...client.ListOption,
		) error {
			if test.fail == "list" {
				return errRejected
			}
			return reader.List(ctx, list, opts...)
		}, SubResourceUpdate: func(ctx context.Context, writer client.Client, name string,
			obj client.Object, opts ...client.SubResourceUpdateOption,
		) error {
			if test.writes.Add(1) == 2 && test.fail == "retry" {
				return apierrors.NewTimeoutError("timeout", 1)
			}
			if test.fail == "conflict" {
				return errRejected
			}
			if err := writer.SubResource(name).Update(ctx, obj, opts...); err != nil {
				return err
			}
			if test.fail == "changed" || test.fail == "retry" {
				test.samples[1].Samples[0].State = r.Unknown
			}
			if test.fail == "lost" {
				return errRejected
			}
			return nil
		}}).Build()
	test.rec = &eg.Reconciler{
		Source: test, Reader: test.store, Client: test.store, Namespace: test.key.Namespace,
		Timeout: time.Second, Engine: test, Traffic: test, Enabled: true,
	}
	return test
}

var errRejected = errors.New("write interrupted")

func (test *pair) Load(ctx context.Context, key client.ObjectKey) (*api.EngineGroup, *r.Inventory, error) {
	group := &api.EngineGroup{}
	if err := test.store.Get(ctx, key, group); err != nil {
		return nil, nil, err
	}
	inv := &r.Inventory{Mode: api.Recover, Desired: 2}
	for i := range group.Status.Replicas {
		inv.Leaders = append(inv.Leaders, group.Status.Replicas[i].ReplicaBinding)
	}
	return group, inv, nil
}

func (test *pair) Inspect(_ context.Context, replica *r.Replica) (*r.Topology, error) {
	if test.fail == "peer" && replica.State.GroupIndex.IntValue() == 1 {
		return nil, apierrors.NewServiceUnavailable("read failed")
	}
	return &r.Topology{
		Mode: api.Recover, Target: test.targets[replica.State.GroupIndex.IntValue()],
		Stable: true, Isolated: true, Gated: true, Owner: metav1.OwnerReference{UID: replica.Spec.Set.UID},
	}, nil
}

func (test *pair) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	idx := 0
	if target.Endpoints[0].Member.Pod.UID == "leader1" {
		idx = 1
	} else if test.fail == "timeout" {
		<-ctx.Done()
		return nil
	}
	snap := test.samples[idx]
	snap.Samples = slices.Clone(snap.Samples)
	return &snap
}

func (test *pair) Dispatch(ctx context.Context, _ *r.Target, st *api.ReplicaStatus) error {
	test.calls[st.GroupIndex.IntValue()].Add(1)
	group, _, err := test.Load(ctx, test.key)
	if err != nil {
		return err
	}
	for i := range group.Status.Replicas {
		if action := group.Status.Replicas[i].Pending; action == nil || !action.Issued {
			return errRejected
		}
	}
	return nil
}
func (*pair) Idle(context.Context, *r.Target, []api.Member) error { return nil }
func (*pair) Published(*r.Replica, *r.Target) bool                { return true }
func (*pair) Closed(_ context.Context, _ *r.Replica, _ *r.Target, _ string, idle func() error) error {
	return idle()
}

func (test *pair) tick(t *testing.T) *api.GroupStatus {
	t.Helper()
	result, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
	if err != nil || result.RequeueAfter <= 0 {
		t.Fatal("reconcile", result, err)
	}
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	return &group.Status
}

func TestSiblingCommandsShareOneWrite(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"success", "conflict", "lost"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			test := newPair(t, r.Pause)
			test.fail = failure
			_, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
			if (failure != "success") != errors.Is(err, errRejected) || test.writes.Load() != 1 {
				t.Fatalf("write %v %d", err, test.writes.Load())
			}
			test.fail = ""
			for i := range test.calls {
				if (failure == "success") != (test.calls[i].Load() == 1) {
					t.Fatalf("premature dispatch for replica %d", i)
				}
			}
			test.tick(t)
			for i := range test.calls {
				want := int32(1)
				if failure == "lost" {
					want = 0
				}
				if test.calls[i].Load() != want {
					t.Fatalf("lost or replayed command %d", i)
				}
			}
		})
	}
}

func TestSiblingsShareGrowthLimit(t *testing.T) {
	t.Parallel()
	test := newPair(t, r.Reserve)
	for _, claim := range []string{api.GrowthPending, api.GrowthAdmitted} {
		status := test.tick(t)
		if status.Replicas[0].GrowthClaim != claim || status.Replicas[1].GrowthClaim != "" ||
			status.AvailableReplicas != 2 || meta.IsStatusConditionTrue(status.Conditions, "FullCapacity") {
			t.Fatalf("lost reduced service or admitted two drains: %+v", status)
		}
	}
}

func TestIndependentObservations(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, "")
		test.fail = "timeout"
		test.samples[1].Samples[1].State = r.Serving
		status := test.tick(t)
		if status.AvailableReplicas != 1 || !meta.IsStatusConditionTrue(status.Conditions, "Available") ||
			!meta.IsStatusConditionTrue(status.Conditions, "Blocked") {
			t.Fatal("a timeout hid healthy service")
		}
		test.fail = ""
		test.tick(t)
		time.Sleep(time.Minute)
		if test.tick(t).Replicas[0].Pending != nil {
			t.Fatal("confirmation crossed a gap")
		}
		time.Sleep(time.Second)
		test.samples[0].Samples[1].State = r.Unknown
		test.tick(t)
		test.samples[0].Samples[1].State = r.Terminal
		time.Sleep(time.Second)
		if test.tick(t).Replicas[0].Pending != nil {
			t.Fatal("an unknown sample confirmed a fault")
		}
		time.Sleep(2 * time.Second)
		status = test.tick(t)
		if action := status.Replicas[0].Pending; action == nil || action.Kind != r.Drain || status.Replicas[1].Pending != nil {
			t.Fatal("lost a confirmed failure or drained the healthy sibling")
		}
	})
}

func TestChangeDuringSharedCommit(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"changed", "retry"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			test := newPair(t, r.Pause)
			test.fail = failure
			status := test.tick(t)
			if !status.Replicas[0].Pending.Issued || status.Replicas[1].Pending.Issued ||
				test.calls[0].Load() != 1 || test.calls[1].Load() != 0 {
				t.Fatal("dispatched on a stale observation or suppressed a valid sibling")
			}
		})
	}
}

func TestGrowthListFailureDoesNotBlockShrink(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.fail = "list"
		group, _, err := test.Load(t.Context(), test.key)
		if err != nil {
			t.Fatal(err)
		}
		row := &group.Status.Replicas[1]
		row.Admitted = append(row.Admitted, *row.Excluded)
		row.Excluded = nil
		test.samples[1].Samples[1] = r.Sample{Member: row.Admitted[1], State: r.Terminal, LayoutVerified: true}
		test.targets[1].Endpoints[1].Member = row.Admitted[1]
		if err := test.store.Status().Update(t.Context(), group); err != nil {
			t.Fatal(err)
		}
		test.tick(t)
		time.Sleep(2 * time.Second)
		status := test.tick(t)
		blocked := meta.FindStatusCondition(status.Replicas[0].Conditions, "Blocked")
		action := status.Replicas[1].Pending
		if blocked == nil || blocked.Reason != "GrowthDeferred" || action == nil || action.Kind != r.Drain || action.Removing != 1 {
			t.Fatal("growth check prevented emergency shrink")
		}
	})
}

func TestGrowthNeedsServingPeer(t *testing.T) {
	t.Parallel()
	for _, passes := range []int{0, 1, 2} {
		t.Run(strconv.Itoa(passes), func(t *testing.T) {
			t.Parallel()
			test := newPair(t, r.Reserve)
			for range passes {
				test.tick(t)
			}
			test.samples[1].Samples[0].State = r.Unknown
			status := test.tick(t)
			kept := &status.Replicas[0]
			if status.AvailableReplicas != 1 || kept.RouteID != "route0" || kept.GrowthClaim != "" || kept.Pending != nil ||
				meta.FindStatusCondition(kept.Conditions, "Blocked").Reason != "WaitingForServingPeer" {
				t.Fatalf("no other replica can serve: claim=%q pending=%+v conditions=%+v", kept.GrowthClaim, kept.Pending, kept.Conditions)
			}
			test.samples[1].Samples[0].State = r.Serving
			test.tick(t)
			if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
				t.Fatal("did not resume growth after peer recovery")
			}
		})
	}
}

func TestGrowthLeavesOneReplicaServing(t *testing.T) {
	t.Parallel()
	test := newPair(t, r.Reserve)
	cm := &corev1.ConfigMap{}
	if err := test.store.Get(t.Context(), client.ObjectKey{Namespace: test.key.Namespace, Name: r.ConfigName}, cm); err != nil {
		t.Fatal(err)
	}
	cm.Data = map[string]string{"maxConcurrentGrowthPerSet": "2"}
	if err := test.store.Update(t.Context(), cm); err != nil {
		t.Fatal(err)
	}
	test.tick(t)
	st := test.tick(t)
	if st.Replicas[0].GrowthClaim != api.GrowthAdmitted || st.Replicas[1].GrowthClaim != "" ||
		st.Replicas[1].Pending != nil || st.Replicas[1].RouteID != "route1" {
		t.Fatal("the set limit allowed all replicas to drain")
	}
}

func TestPlannedDrainRefreshesHealthyPeer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		group, _, err := test.Load(t.Context(), test.key)
		if err != nil {
			t.Fatal(err)
		}
		peer := &group.Status.Replicas[1]
		member := *peer.Excluded
		peer.Admitted = append(peer.Admitted, member)
		peer.Excluded = nil
		test.targets[1].Endpoints[1].Member = member
		test.samples[1].Samples[1] = r.Sample{Member: member, State: r.Serving, LayoutVerified: true}
		if err := test.store.Status().Update(t.Context(), group); err != nil {
			t.Fatal(err)
		}
		test.tick(t)
		if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
			t.Fatal("expected an admitted drain")
		}
		test.samples[1].Samples[0].State = r.Unknown
		next := test.tick(t)
		if next.Replicas[0].Pending != nil || next.Replicas[0].GrowthClaim != "" || next.Replicas[0].RouteID != "route0" {
			t.Fatal("authorized a planned drain from a cached healthy peer")
		}
	})
}

func TestPlannedDrainRequiresCurrentInventory(t *testing.T) {
	t.Parallel()
	test := newPair(t, r.Reserve)
	test.tick(t)
	status := test.tick(t)
	if status.Replicas[0].GrowthClaim != api.GrowthAdmitted ||
		!meta.IsStatusConditionTrue(status.Replicas[1].Conditions, "Available") {
		t.Fatal("expected an admitted drain and a serving peer")
	}
	test.fail = "peer"
	status = test.tick(t)
	if status.Replicas[0].Pending != nil || status.Replicas[0].GrowthClaim != "" ||
		meta.IsStatusConditionTrue(status.Replicas[1].Conditions, "Available") {
		t.Fatal("relied on stale conditions after peer inspection failed")
	}
}
