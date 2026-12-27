// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestPromotionRequiresPrivateAndPublicProof(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		candidate := run.until(r.Resume)
		run.gateOpen = true
		run.until("WaitingForGates")
		if run.privatePins != 0 || run.publicPins != 0 {
			t.Fatal("sent a pin before the gates observed the candidate")
		}
		run.gateOpen = false
		issued := run.until("PromotionAuthorized")
		if !issued.State.Pending.Issued || issued.State.Pending.ID != candidate.State.Pending.ID ||
			issued.State.RouteID != "" || run.privatePins != 4 || run.publicPins != 0 {
			t.Fatal("missing durable all-rank authorization")
		}
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			expected := gate.ProbeStamp(issued.UID, issued.State.Pending.ID, pod.UID)
			if pod.Annotations[d.Ports] != "" || pod.Annotations[d.GateID] != expected {
				t.Fatal("public gate preceded promotion authorization")
			}
		}
		run.badRoute = true
		failed := run.until("AwaitingRoutedDecode")
		withdraw := failed.State.Pending
		if withdraw.Kind != r.Withdraw || withdraw.OfferID != issued.State.Pending.ID || failed.State.RouteID != "" ||
			run.privatePins != 4 || failed.Status.AvailableReplicas != 0 {
			t.Fatal("failed public check did not retract the whole offer")
		}
		run.tick()
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			if pod.Annotations[d.Ports] != "" || pod.Annotations[d.GateID] != gate.Stamp(failed.UID, withdraw.ID, pod.UID, false) {
				t.Fatal("missing compensating close")
			}
		}
		run.gateOpen = true
		time.Sleep(2 * time.Minute)
		for range 3 {
			if held := run.tick(); held.State.Pending == nil || held.State.Pending.ID != withdraw.ID ||
				held.State.Pending.Kind != r.Withdraw || len(run.calls) != 0 {
				t.Fatal("metadata or timeout acknowledged an unprojected close")
			}
		}
		run.gateOpen, run.badRoute = false, false
		run.until("OfferWithdrawn")
		full := run.until("AllMembersServing")
		if full.State.RouteID == "" || full.State.RouteID == withdraw.OfferID || run.publicPins != 4 {
			t.Fatal("a fresh public path did not complete promotion")
		}
	})
}

func TestPartialPromotionRetractsExactOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		group := run.until("PromotionAuthorized")
		run.tick()
		run.setMode(group, "Observe")
		failed := run.until("RecoveryPaused")
		if action := failed.State.Pending; action == nil || action.Kind != r.Withdraw || action.OfferID != group.State.Pending.ID {
			t.Fatal("lost partial promotion")
		}
		run.until("OfferWithdrawn")
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			if pod.Annotations[d.Ports] != "" || !gate.ClosedFor(pod.Annotations[d.GateID], group.UID, pod.UID) {
				t.Fatal("left a partial promotion")
			}
		}
	})
}
