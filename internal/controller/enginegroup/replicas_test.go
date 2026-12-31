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
	eg.Operations
	store       client.Client
	rec         *eg.Reconciler
	key         client.ObjectKey
	targets     [3]r.Target
	samples     [3]r.Snapshot
	calls       [3]atomic.Int32
	routes      [3]atomic.Int32
	fail        string
	writes      atomic.Int32
	allowSingle bool
}

const growth = "growth"

func endpoint(m *api.Member) r.Endpoint {
	return r.Endpoint{Member: *m, IP: "127.0.0.1", ResourceVersion: "1", PortsSet: true, Ports: "8000"}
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
	test := &pair{key: client.ObjectKey{Name: "decode", Namespace: "serving"}}
	group := &api.LWSRecovery{ObjectMeta: metav1.ObjectMeta{
		Name: test.key.Name, Namespace: test.key.Namespace, UID: "group",
		Finalizers: []string{api.Finalizer}, OwnerReferences: lwsOwner(test.key.Name, "lws"),
	}, Spec: api.GroupSpec{LWS: api.Ref{Name: test.key.Name, UID: "lws"}, Set: api.Ref{UID: "set"}}}
	for idx := range count {
		suffix := strconv.Itoa(int(idx))
		members := []api.Member{
			{Pod: api.Ref{Name: "leader" + suffix, UID: types.UID("leader" + suffix)}, ContainerID: "c", Port: 8000},
			{Pod: api.Ref{Name: "worker" + suffix, UID: types.UID("worker" + suffix)}, ContainerID: "d", Port: 8000, Slot: 1},
		}
		row := api.ReplicaStatus{ReplicaBinding: api.ReplicaBinding{
			GroupIndex: intstr.FromInt32(idx), GroupKey: suffix,
			LeaderPodUID: members[0].Pod.UID, LeaderPodName: members[0].Pod.Name, Size: 2,
		}, Admitted: members, Engine: "test", Model: "test", Version: r.Version}
		test.targets[idx] = r.Target{
			Engine: "test", Model: "test", Recover: true,
			Endpoints: []r.Endpoint{endpoint(&members[0]), endpoint(&members[1])},
		}
		test.samples[idx] = r.Snapshot{Expected: 2, Samples: []r.Sample{
			{Member: members[0], State: r.Serving}, {Member: members[1], State: r.Terminal},
		}}
		switch phase {
		case r.Command:
			test.samples[idx].Samples[1].State = r.Paused
		case growth:
			row.Excluded = &members[1]
			row.Admitted = members[:1]
			standby := api.Member{Pod: api.Ref{Name: "standby" + suffix, UID: types.UID("standby" + suffix)}, ContainerID: "new", Slot: 1}
			test.samples[idx].Samples[1] = r.Sample{Member: standby, State: r.Starting}
			test.targets[idx].Endpoints[1].Member = standby
			test.targets[idx].Endpoints[1].Ports = ""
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
			if test.fail == "reused" {
				test.targets[0].Endpoints[1].Member.Pod.UID = "successor"
			}
			if test.fail == "lost" {
				return errRejected
			}
			return nil
		}}).Build()
	test.rec = &eg.Reconciler{
		Discovery: test, Disruption: test, Reader: test.store, Client: test.store, Namespace: test.key.Namespace,
		Timeout: time.Second, Engines: map[string]r.Plugin{"test": test}, Ops: test, Enabled: true,
	}
	return test
}

var errRejected = errors.New("write interrupted")

func (test *pair) Load(ctx context.Context, key client.ObjectKey) (*api.LWSRecovery, *r.Inventory, error) {
	group := &api.LWSRecovery{}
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

func (test *pair) Replica(_ context.Context, replica *r.Replica) (*r.Topology, error) {
	if test.fail == "peer" && replica.State.GroupIndex.IntValue() == 1 {
		return nil, apierrors.NewServiceUnavailable("read failed")
	}
	target := test.targets[replica.State.GroupIndex.IntValue()]
	target.Endpoints = slices.Clone(target.Endpoints)
	if action := replica.State.Pending; action != nil && action.Issued {
		target.LookupID = action.ID
	}
	return &r.Topology{
		Mode: api.Recover, Policy: r.DrainPolicy{AllowSingle: test.allowSingle, Desired: 1},
		Target: target,
		Stable: true, Isolated: true,
		Owner: metav1.OwnerReference{UID: replica.Spec.Set.UID},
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

func (test *pair) Route(_ context.Context, group *r.Replica, _ *r.Topology, advertise bool) (bool, error) {
	if !advertise || group.State.Pending == nil || !group.State.Pending.Issued {
		return false, errRejected
	}
	test.routes[group.State.GroupIndex.IntValue()].Add(1)
	return false, nil
}

func (test *pair) Dispatch(ctx context.Context, in r.Input) error {
	st := in.State
	test.calls[st.GroupIndex.IntValue()].Add(1)
	group, _, err := test.Load(ctx, test.key)
	if err != nil {
		return err
	}
	for i := range group.Status.Replicas {
		saved := &group.Status.Replicas[i]
		if saved.LeaderPodUID == st.LeaderPodUID && saved.Pending != nil && saved.Pending.ID == st.Pending.ID && saved.Pending.Issued {
			if test.fail == "uncertain" {
				return errRejected
			}
			return nil
		}
	}
	panic("missing durable intent")
}

func (test *pair) Verify(_ context.Context, in r.Input, _ []api.Member) error {
	if test.fail == "verify" && in.State.LeaderPodUID == "leader1" {
		return errRejected
	}
	return nil
}

func (*pair) Plan(in r.Input) r.Decision {
	st := in.State
	if st.Pending != nil && st.Pending.Kind == r.Command {
		return r.Decision{Kind: r.Wait, Reason: "Unconfirmed"}
	}
	if in.Snapshot.Samples[0].State != r.Serving {
		return r.Decision{Kind: r.Block, Reason: "Unavailable"}
	}
	worker := in.Snapshot.Samples[1]
	switch worker.State {
	case r.Starting:
		return r.Decision{Kind: r.Command, Payload: "{}", Joining: []api.Member{worker.Member}, Disruptive: true}
	case r.Terminal:
		if !in.Confirmed {
			return r.Decision{Kind: r.Wait, Reason: "ConfirmingTerminalMember"}
		}
		return r.Decision{Kind: r.Command, Payload: "{}", Removing: 1}
	case r.Paused:
		return r.Decision{Kind: r.Command, Payload: "{}"}
	case r.Serving:
		return r.Decision{Kind: r.Ready, State: "{}", Admitted: st.Admitted}
	}
	return r.Decision{Kind: r.Block, Reason: "Unknown"}
}

func (test *pair) Retains(context.Context, *r.Replica, *r.Replica, r.DrainPolicy) error {
	if test.fail == "hpa" {
		return errRejected
	}
	return nil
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
			test := newPair(t, r.Command)
			test.fail = failure
			_, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
			if (failure != "success") != errors.Is(err, errRejected) || test.writes.Load() != 1 {
				t.Fatalf("write %v %d", err, test.writes.Load())
			}
			test.fail = ""
			for i := range 2 {
				if (failure == "success") != (test.calls[i].Load() == 1) {
					t.Fatalf("premature dispatch for replica %d", i)
				}
			}
			test.tick(t)
			for i := range 2 {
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
	test := newPair(t, growth)
	for _, claim := range []string{api.GrowthPending, api.GrowthAdmitted} {
		status := test.tick(t)
		if status.Replicas[0].GrowthClaim != claim || status.Replicas[1].GrowthClaim != "" ||
			status.AvailableReplicas != 2 || meta.IsStatusConditionTrue(status.Conditions, "FullCapacity") {
			t.Fatalf("lost reduced service or admitted two actions: %+v", status)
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
		if action := status.Replicas[0].Pending; action == nil || action.Kind != r.Command || status.Replicas[1].Pending != nil {
			t.Fatal("lost a confirmed failure or actioned the healthy sibling")
		}
	})
}

func TestChangeDuringSharedCommit(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{"changed", "retry"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			test := newPair(t, r.Command)
			test.fail = failure
			status := test.tick(t)
			if !status.Replicas[0].Pending.Issued || status.Replicas[1].Pending != nil ||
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
	test.samples[1].Samples[1] = r.Sample{Member: member, State: state}
	test.targets[1].Endpoints[1].Ports = "8000"
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
}

func TestGrowthListFailureDoesNotBlockShrink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, growth)
		test.fail = "list"
		test.admitPeerWorker(t, r.Terminal)
		test.tick(t)
		time.Sleep(2 * time.Second)
		status := test.tick(t)
		blocked := meta.FindStatusCondition(status.Replicas[0].Conditions, "Blocked")
		action := status.Replicas[1].Pending
		if blocked == nil || blocked.Reason != "GrowthDeferred" || action == nil || action.Kind != r.Command || action.Removing != 1 {
			t.Fatal("growth check prevented emergency shrink")
		}
	})
}

func TestGrowthNeedsServingPeer(t *testing.T) {
	t.Parallel()
	for _, passes := range []int{0, 1, 2} {
		t.Run(strconv.Itoa(passes), func(t *testing.T) {
			t.Parallel()
			test := newPair(t, growth)
			for range passes {
				test.tick(t)
			}
			test.samples[1].Samples[0].State = r.Unknown
			status := test.tick(t)
			kept := &status.Replicas[0]
			if status.AvailableReplicas != 1 || kept.VerifiedAt == nil || kept.GrowthClaim != "" || kept.Pending != nil ||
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

func TestSerializePlannedActionsPerLWS(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, growth, 3)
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
		st.Replicas[1].Pending != nil || st.Replicas[1].VerifiedAt == nil ||
		st.Replicas[2].GrowthClaim != "" || st.Replicas[2].Pending != nil || st.Replicas[2].VerifiedAt == nil {
		t.Fatal("per-set limit allowed concurrent actions on a single LWS")
	}
	st = test.tick(t)
	if !st.Replicas[0].Pending.Issued || test.calls[0].Load() != 1 ||
		test.calls[1].Load() != 0 || test.calls[2].Load() != 0 {
		t.Fatal("first command must follow its authorization in the same pass")
	}
	// Model a verified rejoin and ensure its released slot goes to one sibling.
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	full := &group.Status.Replicas[0]
	joined := full.Pending.Joining[0]
	joined.Port = 8000
	full.Admitted = append(full.Admitted, joined)
	full.Pending, full.Excluded, full.GrowthClaim = nil, nil, ""
	test.targets[0].Endpoints[1].Member = joined
	test.samples[0].Samples[1] = r.Sample{Member: joined, State: r.Serving}
	test.targets[0].Endpoints[1].Ports = "8000"
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
	test.tick(t)
	st = test.tick(t)
	if st.Replicas[0].GrowthClaim != "" || st.Replicas[1].GrowthClaim != api.GrowthAdmitted || st.Replicas[2].GrowthClaim != "" {
		t.Fatal("the next sibling did not receive the released slot")
	}
}

func TestPlannedActionRefreshesHealthyPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, growth)
		test.admitPeerWorker(t, r.Serving)
		test.tick(t)
		if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
			t.Fatal("expected an admitted action")
		}
		test.samples[1].Samples[0].State = r.Unknown
		next := test.tick(t)
		if next.Replicas[0].Pending != nil || next.Replicas[0].GrowthClaim != "" || next.Replicas[0].VerifiedAt == nil {
			t.Fatal("authorized a planned action from a cached healthy peer")
		}
	})
}

func TestPlannedActionRequiresCurrentInventory(t *testing.T) {
	t.Parallel()
	test := newPair(t, growth)
	test.tick(t)
	status := test.tick(t)
	if status.Replicas[0].GrowthClaim != api.GrowthAdmitted ||
		!meta.IsStatusConditionTrue(status.Replicas[1].Conditions, "Available") {
		t.Fatal("expected an admitted action and a serving peer")
	}
	test.fail = "peer"
	status = test.tick(t)
	if status.Replicas[0].Pending != nil || status.Replicas[0].GrowthClaim != "" ||
		meta.IsStatusConditionTrue(status.Replicas[1].Conditions, "Available") {
		t.Fatal("relied on stale conditions after peer inspection failed")
	}
}

func TestFaultActionCannotCoverPlannedGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, growth)
		test.admitPeerWorker(t, r.Terminal)
		test.tick(t)
		time.Sleep(2 * time.Second)
		status := test.tick(t)
		planned, emergency := status.Replicas[0], status.Replicas[1]
		hold := meta.FindStatusCondition(planned.Conditions, "Blocked")
		if hold == nil || hold.Reason != "WaitingForServingPeer" ||
			planned.GrowthClaim != "" || planned.Pending != nil || planned.VerifiedAt == nil ||
			emergency.Pending == nil || emergency.Pending.Kind != r.Command || emergency.Pending.Removing != 1 {
			t.Fatal("counted an emergency action as a serving peer")
		}
		test.tick(t)
		if test.calls[0].Load() != 0 || test.calls[1].Load() != 1 {
			t.Fatal("expected only the emergency action to proceed")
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
			test := newPair(t, growth)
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
			test := newReplicas(t, growth, 1)
			test.allowSingle = true
			if test.tick(t).Replicas[0].GrowthClaim != api.GrowthPending {
				t.Fatal("missing initial reservation")
			}
			other := &api.LWSRecovery{ObjectMeta: metav1.ObjectMeta{
				Name: "other", Namespace: test.key.Namespace, UID: uid, Finalizers: []string{api.Finalizer},
				OwnerReferences: lwsOwner("other", "other-lws"),
			}, Spec: api.GroupSpec{LWS: api.Ref{Name: "other", UID: "other-lws"}, Set: api.Ref{UID: "set"}}}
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
				if st.GrowthClaim != want || st.Pending != nil || st.VerifiedAt == nil {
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
		if pending := test.tick(t).Replicas[0].Pending; pending == nil || pending.Kind != r.Command {
			t.Fatal("did not confirm the new loss")
		}
	})
}

func (test *pair) restart() {
	test.rec = &eg.Reconciler{
		Discovery: test, Disruption: test, Reader: test.store, Client: test.store,
		Namespace: test.key.Namespace, Timeout: time.Second, Engines: map[string]r.Plugin{"test": test}, Ops: test, Enabled: true,
	}
}

func TestAmbiguousCommandSurvivesRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, r.Command, 1)
		test.fail = "uncertain"
		before := test.tick(t).Replicas[0]
		if before.Pending == nil || !before.Pending.Issued || before.AttemptsRemaining != 7 {
			t.Fatal("missing durable write-ahead record")
		}
		test.fail = ""
		test.restart()
		for _, delay := range []time.Duration{time.Second, 4 * time.Minute} {
			time.Sleep(delay)
			row := test.tick(t).Replicas[0]
			if row.Pending == nil || row.Pending.ID != before.Pending.ID || row.AttemptsRemaining != 7 || test.calls[0].Load() != 1 {
				t.Fatal("replayed or discarded ambiguous command")
			}
		}
	})
}

func TestRejectIdentityChangeAfterIntent(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, r.Command, 1)
	test.fail = "reused"
	row := test.tick(t).Replicas[0]
	if test.calls[0].Load() != 0 || row.Pending != nil || row.AttemptsRemaining != 7 {
		t.Fatal("sent a command to a replacement or lost the attempt charge")
	}
}

func TestRevokedRouteEvidence(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"absent", "empty", "unknown", "timeout", "disabled", "restart"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			test := newReplicas(t, r.Ready, 1)
			test.samples[0].Samples[1].State = r.Serving
			healthy := test.tick(t)
			if healthy.AvailableReplicas != 1 || healthy.Replicas[0].VerifiedAt == nil {
				t.Fatal("missing initial health")
			}
			endpoint := &test.targets[0].Endpoints[0]
			switch scenario {
			case "absent":
				endpoint.Ports, endpoint.PortsSet = "", false
			case "empty":
				endpoint.Ports = ""
			case "unknown":
				test.targets[0].Engine = "unknown"
			case "timeout":
				test.samples[0].Samples[1].State = r.Unknown
			case "disabled":
				test.rec.Enabled = false
			case "restart":
				test.restart()
				test.samples[0].Samples[0].State = r.Unknown
			}
			status := test.tick(t)
			if status.AvailableReplicas != 0 || status.Replicas[0].VerifiedAt != nil || test.calls[0].Load() != 0 {
				t.Fatal("stale health or unproven loss authorized recovery")
			}
			if (test.routes[0].Load() == 1) != (scenario == "empty") {
				t.Fatal("unexpected route repair")
			}
		})
	}
}

func TestInvalidCheckpointAndIncidentLimits(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"unknown-version", "engine", "model", "payload", "no-attempts", "expired"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			test := newReplicas(t, r.Command, 1)
			group, _, err := test.Load(t.Context(), test.key)
			if err != nil {
				t.Fatal(err)
			}
			row := &group.Status.Replicas[0]
			switch scenario {
			case "unknown-version":
				row.Version++
			case "engine":
				row.Engine = "other"
			case "model":
				row.Model = "other"
			case "payload":
				row.EngineState = "broken"
			case "no-attempts":
				deadline := metav1.NewMicroTime(time.Now().Add(time.Minute))
				row.IncidentDeadline = &deadline
			case "expired":
				deadline := metav1.NewMicroTime(time.Now().Add(-time.Minute))
				row.IncidentDeadline = &deadline
				row.AttemptsRemaining = 6
			}
			if err := test.store.Status().Update(t.Context(), group); err != nil {
				t.Fatal(err)
			}
			result := test.tick(t)
			if test.calls[0].Load() != 0 || !meta.IsStatusConditionTrue(result.Conditions, "Blocked") {
				t.Fatal("invalid checkpoint allowed dispatch")
			}
		})
	}
}

func lwsOwner(name string, uid types.UID) []metav1.OwnerReference {
	yes := true
	return []metav1.OwnerReference{{
		Name: name, UID: uid, Kind: r.LWSGVK.Kind,
		APIVersion: r.LWSGVK.GroupVersion().String(), Controller: &yes,
	}}
}

func (test *pair) Set(ctx context.Context, key client.ObjectKey) (r.LWSObservation, error) {
	group, inv, err := test.Load(ctx, key)
	if err != nil {
		return r.LWSObservation{}, err
	}
	return r.LWSObservation{State: r.LWSReady, Owner: group.OwnerReferences[0], Spec: group.Spec, Inventory: inv}, nil
}

func TestGrowthWithoutDisruptionPolicy(t *testing.T) {
	t.Parallel()
	test := newPair(t, growth)
	test.rec.Disruption = nil
	for range 3 {
		row := test.tick(t).Replicas[0]
		if row.GrowthClaim != "" || row.Pending != nil || test.calls[0].Load() != 0 {
			t.Fatal("growth proceeded without scale protection")
		}
	}
}
