// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func wire(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func replay(t *testing.T, st *api.ReplicaStatus, obs r.Observation, cfg *r.Config, id string) r.Transition {
	t.Helper()
	data, sample := wire(t, st), wire(t, obs)
	if bytes.Count(data, []byte("\"uid\":\"pod-0\"")) != 1 {
		t.Fatal("repeated leader identity")
	}
	var saved api.ReplicaStatus
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	first, err := r.Plan(st, obs, cfg, obs.Started, id)
	if err != nil {
		t.Fatal(err)
	}
	again, err := r.Plan(&saved, obs, cfg, obs.Started, id)
	if err != nil || !bytes.Equal(wire(t, first), wire(t, again)) {
		t.Fatalf("plan changed after restart: %+v / %+v (%v)", first, again, err)
	}
	if !bytes.Equal(data, wire(t, st)) || !bytes.Equal(sample, wire(t, obs)) {
		t.Fatal("plan mutated its inputs")
	}
	if r.PhaseOf(again.Next) == r.Invalid {
		t.Fatalf("invalid result of %s: %+v", again.Reason, again.Next)
	}
	return again
}

func TestIssuedResizeAfterRestart(t *testing.T) {
	t.Parallel()
	st, obs := incident()
	cfg := &r.Config{ActionTimeout: time.Minute, ProgressInterval: time.Second, ObservationInterval: 3 * time.Second}
	st.RouteID, st.DrainID = "", "closed"
	st.Pending = &api.Action{
		ExpectedEpoch: "start", TargetDigest: r.RosterDigest(st.Admitted[:3]),
		Kind: r.ScaleDown, ID: "shrink", Removing: 3, StartedAt: metav1.NewMicroTime(obs.Since),
		Deadline: metav1.NewMicroTime(obs.Started.Add(120 * time.Millisecond)),
	}
	st.IncidentDeadline = st.Pending.Deadline.DeepCopy()
	st.AttemptsRemaining = 2
	for i := range 3 {
		obs.Snapshot.Samples[i].State = r.Paused
	}
	issue := replay(t, st, obs, cfg, "new")
	if issue.Action != r.ScaleDown || !issue.Next.Pending.Issued || issue.RequeueAfter != 120*time.Millisecond {
		t.Fatal("missing bounded dispatch", issue)
	}
	wait := replay(t, issue.Next, obs, cfg, "other")
	if wait.Action != "" || wait.Reason != "AwaitingCommand" {
		t.Fatal("reissued after restart", wait)
	}
	obs.Started = st.Pending.Deadline.Time
	for i := range 3 {
		obs.Snapshot.Samples[i].State = r.Serving
	}
	hold := replay(t, wait.Next, obs, cfg, "other")
	if hold.Action != "" || !hold.Blocked || hold.Reason != "OutcomeUnknown" || hold.RequeueAfter != cfg.ObservationInterval {
		t.Fatal("inferred success or replayed on timeout", hold)
	}
	for i := range 3 {
		shrunk(st, &obs.Snapshot.Samples[i])
	}
	commit := replay(t, hold.Next, obs, cfg, "other")
	if commit.Action != "" || r.PhaseOf(commit.Next) != r.Verify || commit.Next.LastCommandID != "shrink" ||
		len(commit.Next.Admitted) != 3 || commit.Next.RouteID != "" {
		t.Fatal("late receipts must pass through verification", commit)
	}
}

func TestConfirmationRequiresANewSample(t *testing.T) {
	t.Parallel()
	st, obs := incident()
	obs.Published = true
	obs.Since = obs.Started.Add(-1900 * time.Millisecond)
	cfg := &r.Config{ConfirmWindow: 2 * time.Second, ProgressInterval: time.Second, ActionTimeout: time.Minute}
	plan := replay(t, st, obs, cfg, "intent")
	if plan.RequeueAfter != 100*time.Millisecond || plan.Next.Pending != nil {
		t.Fatal("missed confirmation boundary", plan)
	}
	due := obs.Started.Add(plan.RequeueAfter)
	stale, err := r.Plan(st, obs, cfg, due, "intent")
	if err != nil || stale.Action != "" || stale.Next.Pending != nil {
		t.Fatal("timer certified a stale sample", stale, err)
	}
	obs.Started = due
	confirmed := replay(t, st, obs, cfg, "intent")
	if confirmed.Action != "" || r.PhaseOf(confirmed.Next) != r.Drain || confirmed.Next.Pending.ID != "intent" {
		t.Fatal("fresh confirmation must only record intent", confirmed)
	}
}

func TestAbsentRecipientExhaustsBudget(t *testing.T) {
	t.Parallel()
	st, obs := incident()
	deadline := metav1.NewMicroTime(obs.Started.Add(time.Minute))
	st.RouteID, st.DrainID = "", "closed"
	st.AttemptsRemaining, st.IncidentDeadline = 2, deadline.DeepCopy()
	st.Pending = &api.Action{
		Kind: r.Pause, ID: "P", Removing: 3, Issued: true, StartedAt: metav1.NewMicroTime(obs.Since), Deadline: deadline,
		ExpectedEpoch: st.MembershipEpoch, TargetDigest: st.RosterDigest, Participants: []int32{0, 1, 2},
	}
	for i := range 3 {
		obs.Snapshot.Samples[i].AbsentID = "P"
	}
	for want := int32(1); want >= 0; want-- {
		plan := replay(t, st, obs, &r.Config{}, "next")
		if plan.Action != r.Pause || plan.Next.AttemptsRemaining != want || len(plan.Next.Pending.RetrySlots) != 3 {
			t.Fatal("retry not charged", plan)
		}
		st = plan.Next
	}
	plan := replay(t, st, obs, &r.Config{}, "next")
	if !plan.Blocked || plan.Action != "" || plan.Next.Pending.ID != "P" || !plan.Next.Pending.Issued ||
		!plan.Next.IncidentDeadline.Equal(&deadline) {
		t.Fatal("exhausted incident was retried", plan)
	}
}
