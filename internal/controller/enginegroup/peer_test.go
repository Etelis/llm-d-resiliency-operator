// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestPlannedCommandNeedsFreshPeer(t *testing.T) {
	for _, failure := range []string{"changed", "verify", "hpa", "peer"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newPair(t, growth)
				test.admitPeerWorker(t, r.Serving)
				test.tick(t)
				if test.tick(t).Replicas[0].GrowthClaim != api.GrowthAdmitted {
					t.Fatal("missing claim")
				}
				test.fail = failure
				st := test.tick(t)
				if test.calls[0].Load() != 0 || st.Replicas[0].Pending != nil {
					t.Fatal("disrupted without current authorization")
				}
				if failure == "changed" && meta.IsStatusConditionTrue(st.Replicas[1].Conditions, "Available") {
					t.Fatal("stale peer health")
				}
				test.fail = ""
				test.samples[1].Samples[0].State = r.Serving
				for range 3 {
					test.tick(t)
				}
				if test.calls[0].Load() != 1 {
					t.Fatal("did not recover after fresh evidence")
				}
			})
		})
	}
}

func TestSingletonProtectsLastRoute(t *testing.T) {
	t.Parallel()
	test := newReplicas(t, growth, 1)
	for range 3 {
		st := test.tick(t).Replicas[0]
		if st.GrowthClaim != "" || st.Pending != nil || st.VerifiedAt == nil || test.calls[0].Load() != 0 {
			t.Fatal("interrupted service without permission")
		}
	}
}

func TestDeferredInterruptionPreservesBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newPair(t, growth)
		test.admitPeerWorker(t, r.Serving)
		for range 9 {
			test.tick(t)
			test.tick(t)
			test.fail = "hpa"
			row := test.tick(t).Replicas[0]
			if row.Pending != nil || row.GrowthClaim != "" || row.IncidentDeadline != nil || row.AttemptsRemaining != 0 {
				t.Fatal("unstarted disruption consumed a future incident")
			}
			test.fail = ""
			time.Sleep(7 * time.Minute)
		}
		for range 3 {
			test.tick(t)
		}
		if test.calls[0].Load() != 1 {
			t.Fatal("interruption stuck after peer and HPA protection recovered")
		}
	})
}
