// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestFirstCloseRejectsUnprovenPeer(t *testing.T) {
	for _, scenario := range []string{"unknown-before-write", "unknown-during-write", "foreign-command"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newPair(t, r.Reserve)
				test.admitPeerWorker(t, r.Serving)
				test.tick(t)
				if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
					t.Fatal("growth not admitted")
				}
				peer := &test.samples[1].Samples[0]
				switch scenario {
				case "unknown-before-write":
					peer.State = r.Unknown
				case "unknown-during-write":
					test.fail = "changed"
				case "foreign-command":
					peer.CommandID = "unexpected"
					peer.CommandState = r.Succeeded
				}
				g := test.tick(t)
				c := meta.FindStatusCondition(g.Replicas[1].Conditions, "Blocked")
				a := meta.FindStatusCondition(g.Replicas[1].Conditions, "Available")
				if c == nil || a == nil {
					t.Fatal("no conditions")
				}
				if test.closes[0].Load() != 0 {
					t.Fatal("closed without a serving peer")
				}
				if scenario == "foreign-command" && c.Reason != "ForeignCommand" {
					t.Fatal("missing hold")
				}
				if scenario == "unknown-during-write" && peer.State != r.Unknown {
					t.Fatal("interceptor not exercised")
				}
				test.fail = ""
				peer.State, peer.CommandID, peer.CommandState = r.Serving, "", ""
				for range 3 {
					test.tick(t)
				}
				if test.closes[0].Load() != 1 {
					t.Fatal("expected one close after a fresh proof")
				}
			})
		})
	}
}

type failedPin struct{ *pair }

func (test failedPin) Routed(_ context.Context, rep *r.Replica, _ *r.Target, _ string) error {
	if rep.State.LeaderPodUID == "leader1" {
		return errors.New("simulated failed completion")
	}
	return nil
}

func TestFailedReplacementPinCannotProtectGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, r.Reserve)
		test.rec.Traffic = failedPin{test}
		g, _, err := test.Load(t.Context(), test.key)
		if err != nil {
			t.Fatal(err)
		}
		row := &g.Status.Replicas[1]
		row.Pending = &api.Action{
			Kind: r.Replace, ID: "replace",
			StartedAt: metav1.NewMicroTime(time.Now().Add(-time.Second)), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
		}
		test.samples[1].Samples[1] = r.Sample{Member: *row.Excluded, State: r.Terminal, LayoutVerified: true}
		test.targets[1].Endpoints[1].Member = *row.Excluded
		attest(row, &test.samples[1])
		if err := test.store.Status().Update(t.Context(), g); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			s := test.tick(t)
			st := s.Replicas[1]
			why := meta.FindStatusCondition(st.Conditions, "Blocked")
			if why == nil || why.Reason != "AwaitingRoutedDecode" || meta.IsStatusConditionTrue(st.Conditions, "Available") ||
				s.Replicas[0].GrowthClaim != "" || test.closes[0].Load() != 0 {
				t.Fatalf("failed pin still authorized growth: %+v", st)
			}
		}
	})
}

func TestSingletonProtectsLastRoute(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, r.Reserve, 1)
	for range 3 {
		st := test.tick(t).Replicas[0]
		if st.GrowthClaim != "" || st.Pending != nil || st.RouteID == "" || test.closes[0].Load() != 0 {
			t.Fatal("interrupted service without permission")
		}
	}
}
