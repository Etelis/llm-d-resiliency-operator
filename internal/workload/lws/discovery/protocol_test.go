// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func (run *flow) takeover() {
	old := run.rec
	run.rec = &enginegroup.Reconciler{
		Reader: old.Reader, Client: old.Client, Namespace: old.Namespace,
		Source: old.Source, Engine: old.Engine, Ops: old.Ops, Traffic: old.Traffic, Timeout: old.Timeout, Enabled: old.Enabled,
	}
}

func TestPauseCleanupNeedsMatchingReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.delayedPause = true
		a := run.until("CommandIssued").State.Pending
		run.takeover()
		for _, id := range []string{"", "wrong"} {
			run.pause[0] = id
			st := run.tick().State
			if st.Pending == nil || st.Pending.ID != a.ID || st.RouteID != "" || len(run.calls) != 3 {
				t.Fatal("cleanup consumed issued pause")
			}
		}
		run.pause[0] = a.ID
		run.until("ServiceVerified")
		if len(run.calls) != 6 {
			t.Fatal("duplicate send after receipt")
		}
	})
}

func TestGrowthWaitsForPreparation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.preparing = true
		a := run.until("CommandIssued").State.Pending
		run.takeover()
		for i := range 3 {
			if got := run.tick().State; got.RouteID != "" || got.Pending.ID != a.ID || run.instance[3] != "" || len(run.calls) != 9 {
				t.Fatal("launched before preparation", i)
			}
			run.outcome[i] = "prepared"
		}
		run.outcome[1] = "failed"
		if got := run.tick(); why(got, "Blocked") != "CommandFailed" || run.instance[3] != "" ||
			got.State.GrowthClaim != api.GrowthAdmitted {
			t.Fatal("failed preparation released the standby")
		}
	})
}

func TestGrowthReplaysOnlyProvenAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.absent[1], run.preparing = true, true
		issued := run.until("CommandUnconfirmed").State
		if len(run.calls) != 8 {
			t.Fatal("expected partial fan-out")
		}
		run.takeover()
		retried := run.tick().State
		if len(run.calls) != 9 || run.request[1] != issued.Pending.ID || retried.AttemptsRemaining != issued.AttemptsRemaining-1 ||
			!retried.IncidentDeadline.Equal(issued.IncidentDeadline) {
			t.Fatal("incorrect retry", run.calls)
		}
		for i := range 3 {
			run.outcome[i] = "prepared"
		}
		run.until("AllMembersServing")
		if len(run.calls) != 10 {
			t.Fatal("expected one launch")
		}
	})
}

func TestPreparedPeerConflictsWithAbsence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.absent[1] = true
		issued := run.until("CommandUnconfirmed").State
		run.takeover()
		got := run.tick()
		if why(got, "Blocked") != "InconsistentReceipts" || got.State.Pending.ID != issued.Pending.ID || len(run.calls) != 8 {
			t.Fatal("retried a collective past preparation")
		}
	})
}

func TestUnqualifiedStandbyNeverCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.unqualified = true
		for range 4 {
			st := run.tick().State
			if st.RouteID == "" || st.GrowthClaim != "" || len(run.calls) != 6 {
				t.Fatal("unqualified growth")
			}
		}
		run.unqualified = false
		run.until(r.Drain)
		run.unqualified = true
		if st := run.tick().State; st.Pending != nil || st.GrowthClaim != "" || st.RouteID == "" {
			t.Fatal("lost standby still admitted")
		}
	})
}

func TestLostDrainReplyNeedsStandbyRecheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		g := run.until(r.Drain)
		g.Status.Replicas[0].Pending.Issued = true
		must(t, run.rec.Client.Status().Update(t.Context(), g.EngineGroup))
		run.takeover()
		run.unqualified = true
		run.tick()
		pod := &corev1.Pod{}
		must(t, run.rec.Client.Get(t.Context(), client.ObjectKeyFromObject(run.pods[0]), pod))
		if pod.Annotations[d.Ports] == "8200" && run.read().State.GrowthClaim == api.GrowthAdmitted {
			return
		}
		t.Fatal("closed after losing the qualified standby or dropped the disputed claim")
	})
}

func TestAbsoluteIncidentDeadlineSurvivesTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		run.busy = true
		first := run.until("AwaitingDrain").State
		for range 5 {
			time.Sleep(61 * time.Second)
			run.takeover()
			current := run.tick().State
			if current.Pending == nil || current.Pending.ID != first.Pending.ID ||
				!current.IncidentDeadline.Equal(first.IncidentDeadline) ||
				current.Pending.Deadline.After(first.IncidentDeadline.Time) || current.GrowthClaim != api.GrowthAdmitted {
				t.Fatal("extended incident")
			}
		}
		run.busy = false
		for range 3 {
			g := run.tick()
			if len(run.calls) != 6 || g.State.Pending.Kind != r.Drain || g.State.GrowthClaim != api.GrowthAdmitted ||
				why(g, "Blocked") != "ActionTimedOut" && why(g, "Blocked") != "IncidentExhausted" {
				t.Fatal("late effect", g.State)
			}
		}
	})
}
