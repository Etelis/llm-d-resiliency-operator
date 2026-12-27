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
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
)

type pair struct {
	r.Driver
	eg.Traffic
	eg.Operations
	store       client.Client
	rec         *eg.Reconciler
	key         client.ObjectKey
	targets     [3]r.Target
	samples     [3]r.Snapshot
	calls       [2]atomic.Int32
	closes      [3]atomic.Int32
	fail        string
	writes      atomic.Int32
	allowSingle bool
}

func attest(row *api.ReplicaStatus, snap *r.Snapshot) {
	row.MembershipEpoch, row.RosterDigest = "epoch", r.RosterDigest(row.Admitted)
	for i := range snap.Samples {
		snap.Samples[i].MembershipEpoch, snap.Samples[i].RosterDigest = row.MembershipEpoch, row.RosterDigest
	}
	if row.Pending != nil {
		row.Pending.ExpectedEpoch, row.Pending.TargetDigest = row.MembershipEpoch, row.RosterDigest
		row.IncidentDeadline = row.Pending.Deadline.DeepCopy()
		row.AttemptsRemaining = 8
	}
}

func newPair(t *testing.T, phase string) *pair {
	t.Helper()
	return newReplicas(t, phase, 2)
}

func newReplicas(t *testing.T, phase string, count int32) *pair {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	test := &pair{Traffic: &routing.Verifier{}, key: client.ObjectKey{Name: "decode", Namespace: "serving"}}
	group := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{
		Name: test.key.Name, Namespace: test.key.Namespace, UID: "group",
		Finalizers: []string{api.Finalizer},
	}, Spec: api.GroupSpec{Set: api.Ref{UID: "set"}}}
	for idx := range count {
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
		attest(&row, &test.samples[idx])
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
		Timeout: time.Second, Engine: test, Traffic: test, Ops: test, Enabled: true,
	}
	return test
}

var errRejected = errors.New("write interrupted")

func (test *pair) Load(ctx context.Context, key client.ObjectKey) (*api.EngineGroup, *r.Inventory, error) {
	group := &api.EngineGroup{}
	if err := test.store.Get(ctx, key, group); err != nil {
		return nil, nil, err
	}
	inv := &r.Inventory{
		Mode: api.Recover, Desired: int64(len(group.Status.Replicas)),
		Policy: r.DrainPolicy{AllowSingle: test.allowSingle},
	}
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
		Mode: api.Recover, Policy: r.DrainPolicy{AllowSingle: test.allowSingle, Desired: 1},
		Target: test.targets[replica.State.GroupIndex.IntValue()],
		Stable: true, Isolated: true, Gated: true, Owner: metav1.OwnerReference{UID: replica.Spec.Set.UID},
	}, nil
}

func (test *pair) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	idx := 0
	switch target.Endpoints[0].Member.Pod.UID {
	case "leader1":
		idx = 1
	case "leader2":
		idx = 2
	default:
		if test.fail == "timeout" {
			<-ctx.Done()
			return nil
		}
	}
	snap := test.samples[idx]
	snap.Samples = slices.Clone(snap.Samples)
	return &snap
}

func (test *pair) Route(ctx context.Context, group *r.Replica, _ *r.Topology, advertise bool) (bool, error) {
	before, _, err := test.Load(ctx, test.key)
	if err != nil {
		return false, err
	}
	index := group.State.GroupIndex.IntValue()
	saved := &before.Status.Replicas[index]
	action := saved.Pending
	if advertise || action == nil || action.Kind != r.Drain || action.ID != group.State.Pending.ID ||
		saved.Excluded != nil && !action.Issued {
		return false, errRejected
	}
	test.closes[index].Add(1)
	return false, nil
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

func (test *pair) Idle(context.Context, *r.Target, []api.Member) error {
	if test.fail == "busy" && test.writes.Load() != 0 {
		return errRejected
	}
	return nil
}

func (*pair) Retains(context.Context, *r.Replica, *r.Replica, r.DrainPolicy) error { return nil }

func (*pair) Routed(context.Context, *r.Replica, *r.Target, string) error { return nil }

func (*pair) Published(_ *r.Replica, target *r.Target) bool {
	return target.Endpoints[0].Stamp == "" && target.Endpoints[1].Ports == ""
}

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

func (test *pair) admitPeerWorker(t *testing.T, state string) {
	t.Helper()
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	peer := &group.Status.Replicas[1]
	member := *peer.Excluded
	peer.Admitted = append(peer.Admitted, member)
	peer.Excluded = nil
	test.targets[1].Endpoints[1].Member = member
	test.samples[1].Samples[1] = r.Sample{Member: member, State: state, LayoutVerified: true}
	attest(peer, &test.samples[1])
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
}

func TestGrowthListFailureDoesNotBlockShrink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.fail = "list"
		test.admitPeerWorker(t, r.Terminal)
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

func TestSerializePlannedDrainsPerLWS(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, r.Reserve, 3)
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
		st.Replicas[1].Pending != nil || st.Replicas[1].RouteID != "route1" ||
		st.Replicas[2].GrowthClaim != "" || st.Replicas[2].Pending != nil || st.Replicas[2].RouteID != "route2" {
		t.Fatal("per-set limit allowed concurrent drains on a single LWS")
	}
	st = test.tick(t)
	if !st.Replicas[0].Pending.Issued || test.closes[0].Load() != 1 ||
		test.closes[1].Load() != 0 || test.closes[2].Load() != 0 {
		t.Fatal("first close must follow its authorization in the same pass")
	}
	// Model a verified rejoin and ensure its released slot goes to one sibling.
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	full := &group.Status.Replicas[0]
	joined := full.Pending.Joining[0]
	joined.Instance = "launched"
	full.Admitted = append(full.Admitted, joined)
	full.Pending, full.Excluded, full.GrowthClaim, full.RouteID = nil, nil, "", "restored"
	test.targets[0].Endpoints[1].Member = joined
	test.samples[0].Samples[1] = r.Sample{Member: joined, State: r.Serving, LayoutVerified: true}
	attest(full, &test.samples[0])
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
	test.tick(t)
	st = test.tick(t)
	if st.Replicas[0].GrowthClaim != "" || st.Replicas[1].GrowthClaim != api.GrowthAdmitted || st.Replicas[2].GrowthClaim != "" {
		t.Fatal("the next sibling did not receive the released slot")
	}
}

func TestPlannedDrainRefreshesHealthyPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.admitPeerWorker(t, r.Serving)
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

func TestIssuedDrainNeedsPeerBeforeFirstPatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.tick(t)
		test.tick(t)
		group, _, err := test.Load(t.Context(), test.key)
		if err != nil {
			t.Fatal(err)
		}
		// The prior manager lost its acknowledgement before it could patch.
		action := group.Status.Replicas[0].Pending
		action.Issued = true
		if err := test.store.Status().Update(t.Context(), group); err != nil {
			t.Fatal(err)
		}
		test.samples[1].Samples[0].State = r.Unknown
		for pass := range 3 {
			if pass == 1 {
				time.Sleep(4 * time.Minute)
			}
			st := test.tick(t).Replicas[0]
			if test.closes[0].Load() != 0 || st.Pending == nil || !st.Pending.Issued || st.Pending.ID != action.ID ||
				st.GrowthClaim != api.GrowthAdmitted || st.RouteID != "route0" {
				t.Fatal("patched or abandoned an issued drain with no serving peer")
			}
			if pass != 1 && (!meta.IsStatusConditionTrue(st.Conditions, "Blocked") ||
				meta.FindStatusCondition(st.Conditions, "Blocked").Reason != "WaitingForServingPeer") {
				t.Fatal("missing peer hold")
			}
		}
		test.samples[1].Samples[0].State = r.Serving
		test.tick(t)
		if test.closes[0].Load() != 1 {
			t.Fatal("did not resume the same drain after peer recovery")
		}
	})
}

func TestInterruptedDrainRequiresItsOwnGateStamp(t *testing.T) {
	t.Parallel()
	test := newPair(t, r.Reserve)
	test.tick(t)
	test.tick(t)
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	action := group.Status.Replicas[0].Pending
	action.Issued = true
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
	test.samples[1].Samples[0].State = r.Unknown
	endpoints := test.targets[0].Endpoints
	endpoints[1].Ports = "8200"
	test.tick(t)
	endpoints[1].Ports = ""
	endpoints[0].Stamp = gate.Stamp(group.UID, "other", endpoints[0].Member.Pod.UID, false)
	test.tick(t)
	if test.closes[0].Load() != 0 {
		t.Fatal("foreign routing state bypassed the serving peer check")
	}
	endpoints[0].Stamp = gate.Stamp(group.UID, action.ID, endpoints[0].Member.Pod.UID, false)
	test.tick(t)
	if test.closes[0].Load() != 1 {
		t.Fatal("a partially closed drain must finish even during peer loss")
	}
}

func TestFaultDrainCannotCoverPlannedGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.admitPeerWorker(t, r.Terminal)
		test.tick(t)
		time.Sleep(2 * time.Second)
		status := test.tick(t)
		planned, emergency := status.Replicas[0], status.Replicas[1]
		hold := meta.FindStatusCondition(planned.Conditions, "Blocked")
		if hold == nil || hold.Reason != "WaitingForServingPeer" ||
			planned.GrowthClaim != "" || planned.Pending != nil || planned.RouteID != "route0" ||
			emergency.Pending == nil || emergency.Pending.Kind != r.Drain || emergency.Pending.Removing != 1 {
			t.Fatal("counted an emergency drain as a serving peer")
		}
		test.tick(t)
		if test.closes[0].Load() != 0 || test.closes[1].Load() != 1 {
			t.Fatal("expected only the emergency drain to proceed")
		}
	})
}

func TestGrowthChoiceByIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		reverse bool
		pending bool
	}{
		{name: "reordered", reverse: true},
		{name: "prior claim", pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			test := newPair(t, r.Reserve)
			group, _, err := test.Load(t.Context(), test.key)
			if err != nil {
				t.Fatal(err)
			}
			rows := group.Status.Replicas
			winner, claim := types.UID("leader0"), api.GrowthPending
			if tc.pending {
				rows[1].GrowthClaim = api.GrowthPending
				winner, claim = rows[1].LeaderPodUID, api.GrowthAdmitted
				cm := &corev1.ConfigMap{}
				if err := test.store.Get(t.Context(), client.ObjectKey{Namespace: test.key.Namespace, Name: r.ConfigName}, cm); err != nil {
					t.Fatal(err)
				}
				cm.Data = map[string]string{"maxConcurrentGrowthPerSet": "2"}
				if err := test.store.Update(t.Context(), cm); err != nil {
					t.Fatal(err)
				}
			}
			if tc.reverse {
				slices.Reverse(rows)
			}
			if err := test.store.Status().Update(t.Context(), group); err != nil {
				t.Fatal(err)
			}
			status := test.tick(t)
			for i := range status.Replicas {
				st := &status.Replicas[i]
				want := ""
				if st.LeaderPodUID == winner {
					want = claim
				}
				if st.GrowthClaim != want {
					t.Fatalf("leader %s claim %q, want %q (winner %s)", st.LeaderPodUID, st.GrowthClaim, want, winner)
				}
			}
		})
	}
}

func TestContendingReservations(t *testing.T) {
	t.Parallel()
	for _, uid := range []types.UID{"earlier", "later"} {
		t.Run(string(uid), func(t *testing.T) {
			t.Parallel()
			test := newReplicas(t, r.Reserve, 1)
			test.allowSingle = true
			if test.tick(t).Replicas[0].GrowthClaim != api.GrowthPending {
				t.Fatal("missing initial reservation")
			}
			other := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{
				Name: "other", Namespace: test.key.Namespace, UID: uid, Finalizers: []string{api.Finalizer},
			}, Spec: api.GroupSpec{Set: api.Ref{UID: "set"}}}
			if err := test.store.Create(t.Context(), other); err != nil {
				t.Fatal(err)
			}
			other.Status.Replicas = []api.ReplicaStatus{{GrowthClaim: api.GrowthPending}}
			if err := test.store.Status().Update(t.Context(), other); err != nil {
				t.Fatal(err)
			}
			want := api.GrowthPending
			if uid < "group" {
				want = ""
			}
			for range 2 {
				st := test.tick(t).Replicas[0]
				if st.GrowthClaim != want || st.Pending != nil || st.RouteID == "" {
					t.Fatalf("claim %q while contending with %s, want %q and continued service", st.GrowthClaim, uid, want)
				}
			}
			other.Status.Replicas = nil
			if err := test.store.Status().Update(t.Context(), other); err != nil {
				t.Fatal(err)
			}
			if want == "" && test.tick(t).Replicas[0].GrowthClaim != api.GrowthPending {
				t.Fatal("admitted without reserving again")
			}
			if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
				t.Fatal("did not progress after the other reservation cleared")
			}
		})
	}
}

func TestConflictDoesNotHideAnInterruptedLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, r.Ready, 1)
		test.tick(t)
		time.Sleep(time.Second)
		test.samples[0].Samples[1].State = r.Serving
		test.fail = "conflict"
		_, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
		if !errors.Is(err, errRejected) {
			t.Fatal("expected a rejected status update", err)
		}
		test.fail = ""
		test.samples[0].Samples[1].State = r.Terminal
		time.Sleep(time.Second)
		if test.tick(t).Replicas[0].Pending != nil {
			t.Fatal("confirmed a discontinuous loss across a conflicting status write")
		}
		for range 3 {
			time.Sleep(500 * time.Millisecond)
			if test.tick(t).Replicas[0].Pending != nil {
				t.Fatal("confirmed before the new window elapsed")
			}
		}
		time.Sleep(500 * time.Millisecond)
		if pending := test.tick(t).Replicas[0].Pending; pending == nil || pending.Kind != r.Drain {
			t.Fatal("did not confirm the new loss")
		}
	})
}

func TestDrainProofExpiresDuringStatusWrite(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, r.Pause, 1)
	test.fail = "busy"
	before := test.tick(t).Replicas[0].Pending
	if before == nil || before.Issued || test.calls[0].Load() != 0 {
		t.Fatal("sent a command after drain proof was lost")
	}
	test.fail = ""
	after := test.tick(t).Replicas[0].Pending
	if after == nil || !after.Issued || after.ID != before.ID || test.calls[0].Load() != 1 {
		t.Fatal("did not resume the unsent command after fresh proof")
	}
}
