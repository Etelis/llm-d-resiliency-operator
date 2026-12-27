// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type timedReplicas struct {
	*pair
	callsByLeader []atomic.Int32
	withdrawals   atomic.Int32
	latency       func(int, int32) time.Duration
}

func (test *timedReplicas) Withdraw(context.Context, *r.Replica) (bool, error) {
	test.withdrawals.Add(1)
	return false, nil
}

func (test *timedReplicas) reads() int32 {
	var calls int32
	for i := range test.callsByLeader {
		calls += test.callsByLeader[i].Load()
	}
	return calls
}

func (test *timedReplicas) Inspect(_ context.Context, group *r.Replica) (*r.Topology, error) {
	members := group.State.Admitted
	target := r.Target{Recover: true, Model: "test", Endpoints: []r.Endpoint{{Member: members[0]}, {Member: members[1]}}}
	return &r.Topology{Stable: true, Isolated: true, Gated: true, Mode: api.Recover, Target: target}, nil
}

func (test *timedReplicas) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	leader, worker := target.Endpoints[0].Member, target.Endpoints[1].Member
	var index int
	if _, err := fmt.Sscanf(leader.Pod.Name, "leader%d", &index); err != nil {
		panic(err)
	}
	call := test.callsByLeader[index].Add(1)
	if duration := test.latency(index, call); duration > 0 {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(duration):
		}
	}
	if index < 2 {
		return test.pair.Observe(ctx, target)
	}
	snap := &r.Snapshot{Expected: 2, Samples: []r.Sample{
		{Member: leader, State: r.Serving, LayoutVerified: true},
		{Member: worker, State: r.Serving, LayoutVerified: true},
	}}
	attest(&api.ReplicaStatus{Admitted: []api.Member{leader, worker}}, snap)
	return snap
}

func timedGroup(t *testing.T, count int, latency func(int, int32) time.Duration) *timedReplicas {
	t.Helper()
	test := &timedReplicas{pair: newPair(t, ""), callsByLeader: make([]atomic.Int32, count), latency: latency}
	test.samples[1].Samples[1].State = r.Serving
	group, _, err := test.Load(t.Context(), test.key)
	if err != nil {
		t.Fatal(err)
	}
	for i := 2; i < count; i++ {
		row := group.Status.Replicas[0].DeepCopy()
		row.GroupIndex, row.GroupKey = intstr.FromInt(i), fmt.Sprint(i)
		row.LeaderPodName = fmt.Sprintf("leader%d", i)
		row.LeaderPodUID = types.UID(row.LeaderPodName)
		row.Admitted[0].Pod = api.Ref{Name: row.LeaderPodName, UID: row.LeaderPodUID}
		name := fmt.Sprintf("worker%d", i)
		row.Admitted[1].Pod = api.Ref{Name: name, UID: types.UID(name)}
		row.RosterDigest = r.RosterDigest(row.Admitted)
		row.RouteID = fmt.Sprintf("route%d", i)
		group.Status.Replicas = append(group.Status.Replicas, *row)
	}
	if err := test.store.Status().Update(t.Context(), group); err != nil {
		t.Fatal(err)
	}
	test.rec.Source, test.rec.Engine, test.rec.Timeout = test, test, 10*time.Second
	return test
}

func (test *timedReplicas) poll(t *testing.T) time.Duration {
	t.Helper()
	result, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
	if err != nil || result.RequeueAfter <= 0 {
		t.Fatal(result, err)
	}
	return result.RequeueAfter
}

func TestConfirmationFromFirstReplyToNextStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := timedGroup(t, 2, func(index int, call int32) time.Duration {
			if index == 0 && call <= 2 {
				return 2100 * time.Millisecond
			}
			return 0
		})
		delay := test.poll(t)
		if delay != 500*time.Millisecond {
			t.Errorf("delay after first reply = %s", delay)
		}
		time.Sleep(delay)
		if test.tick(t).Replicas[0].Pending != nil {
			t.Fatal("counted time spent in a terminal read toward confirmation")
		}
		time.Sleep(time.Millisecond)
		if pending := test.tick(t).Replicas[0].Pending; pending == nil || pending.Kind != r.Drain {
			t.Fatal("a new read outside the window did not confirm the loss")
		}
	})
}

func TestGrowthTimersRefreshOnePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.admitPeerWorker(t, r.Serving)
		for _, claim := range []string{api.GrowthPending, api.GrowthAdmitted} {
			result, err := test.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: test.key})
			if err != nil {
				t.Fatal(err)
			}
			group, _, err := test.Load(t.Context(), test.key)
			if err != nil || group.Status.Replicas[0].GrowthClaim != claim {
				t.Fatalf("missed %s on a timer: %v", claim, err)
			}
			time.Sleep(result.RequeueAfter)
		}
		test.samples[1].Samples[0].State = r.Unknown
		if status := test.tick(t); test.closes[0].Load() != 0 || status.AvailableReplicas != 1 {
			t.Fatal("first close used a peer from a previous pass")
		}
	})
}

func TestReplicaObservationIntervals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := timedGroup(t, 2, func(int, int32) time.Duration { return 0 })
		for range 4 {
			delay := test.poll(t)
			if delay != 500*time.Millisecond {
				t.Fatal(delay)
			}
			time.Sleep(delay)
		}
		status := test.tick(t)
		if test.callsByLeader[1].Load() != 1 || test.callsByLeader[0].Load() != 5 ||
			status.Replicas[0].Pending == nil || status.AvailableReplicas != 1 {
			t.Fatalf("fast reads=%d healthy reads=%d available=%d", test.callsByLeader[0].Load(),
				test.callsByLeader[1].Load(), status.AvailableReplicas)
		}
		test.samples[1].Samples[1].State = r.Unknown
		if status = test.tick(t); status.AvailableReplicas > 0 {
			t.Fatal("early watch did not refresh a healthy replica")
		}
	})
}

func TestSlowSiblingsCannotStarveConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := timedGroup(t, 17, func(index int, _ int32) time.Duration {
			if index == 0 {
				return 0
			}
			return 8500 * time.Millisecond
		})
		start := time.Now()
		delay := test.poll(t)
		if elapsed := time.Since(start); elapsed > test.rec.Timeout || delay > time.Millisecond {
			t.Fatalf("expected one bounded batch and prompt backlog retry, got %v + %v", elapsed, delay)
		}
		time.Sleep(delay)
		st := test.tick(t)
		if len(st.Replicas) != 17 || st.Replicas[0].Pending == nil || st.Replicas[0].Pending.Kind != r.Drain {
			t.Fatal("slow siblings prevented confirmation or lost a skipped checkpoint")
		}
		if elapsed := time.Since(start); elapsed > test.rec.Timeout {
			t.Fatalf("drain waited behind a second batch of siblings: %s", elapsed)
		}
		t.Logf("drain saved after %s with 16 slow siblings", time.Since(start))
		for range 2 {
			time.Sleep(time.Millisecond)
			test.tick(t)
		}
		for i := range test.callsByLeader {
			if test.callsByLeader[i].Load() == 0 {
				t.Fatalf("leader %d starved behind earlier jobs", i)
			}
		}
	})
}

func TestWithdrawalAndRotationUnderLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := timedGroup(t, 24, func(int, int32) time.Duration { return 0 })
		test.rec.Ops = test
		test.samples[0].Samples[1].State = r.Serving
		group, _, err := test.Load(t.Context(), test.key)
		if err != nil {
			t.Fatal(err)
		}
		last := &group.Status.Replicas[9] // last in name order
		last.Pending = &api.Action{Kind: r.Withdraw, ID: "close", OfferID: last.RouteID, StartedAt: metav1.NowMicro()}
		if err := test.store.Status().Update(t.Context(), group); err != nil {
			t.Fatal(err)
		}
		for turn := range int32(4) {
			before := test.reads()
			status := test.tick(t)
			if test.withdrawals.Load() != turn+1 || len(status.Replicas) != 24 {
				t.Fatal("a due withdrawal or skipped checkpoint was lost")
			}
			if test.reads()-before > 7 {
				t.Fatal("exceeded one batch including withdrawal")
			}
			time.Sleep(time.Second)
		}
		for i := range test.callsByLeader {
			if i != 9 && test.callsByLeader[i].Load() == 0 {
				t.Fatalf("leader %d was starved by priority work", i)
			}
		}
	})
}

func TestSettingsChangeRestartsConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := timedGroup(t, 2, func(int, int32) time.Duration { return 0 })
		time.Sleep(test.poll(t))
		cm := &corev1.ConfigMap{}
		if err := test.store.Get(t.Context(), client.ObjectKey{Namespace: test.key.Namespace, Name: r.ConfigName}, cm); err != nil {
			t.Fatal(err)
		}
		cm.Data = map[string]string{"confirmWindow": "500ms"}
		if err := test.store.Update(t.Context(), cm); err != nil {
			t.Fatal(err)
		}
		if s := test.tick(t); s.Replicas[0].Pending != nil || test.callsByLeader[1].Load() != 2 {
			t.Fatal("settings change retained terminal evidence or deferred fresh inspection")
		}
		time.Sleep(500 * time.Millisecond)
		if pending := test.tick(t).Replicas[0].Pending; pending == nil || pending.Kind != r.Drain {
			t.Fatal("new confirmation window did not take effect")
		}
	})
}
