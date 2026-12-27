// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery_test

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func member(index int32) api.Member {
	name := fmt.Sprintf("pod-%d", index)
	return api.Member{Slot: index, Pod: api.Ref{Name: name, UID: types.UID(name)}, ContainerID: "c-" + name, Instance: "start"}
}

func checkpoint(st *api.ReplicaStatus, samples []r.Sample) {
	st.MembershipEpoch, st.RosterDigest = "start", r.RosterDigest(st.Admitted)
	for i := range samples {
		samples[i].MembershipEpoch, samples[i].RosterDigest = st.MembershipEpoch, st.RosterDigest
	}
}

func shrunk(st *api.ReplicaStatus, s *r.Sample) {
	s.CommandID, s.CommandState = st.Pending.ID, r.Succeeded
	s.MembershipEpoch, s.RosterDigest = st.Pending.ID, st.Pending.TargetDigest
	s.PauseID = ""
}

func incident() (*api.ReplicaStatus, r.Observation) {
	status := &api.ReplicaStatus{RouteID: "initial"}
	snap := &r.Snapshot{Expected: 4}
	for i := range int32(4) {
		current := member(i)
		status.Admitted = append(status.Admitted, current)
		snap.Samples = append(snap.Samples, r.Sample{State: r.Serving, Member: current, LayoutVerified: true})
	}
	checkpoint(status, snap.Samples)
	since := time.Unix(100, 0)
	snap.Samples[3].State = r.Terminal
	return status, r.Observation{Snapshot: snap, Since: since, Started: since.Add(5 * time.Second)}
}

func TestConfirmDistinctSamples(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	cfg := r.Config{ConfirmWindow: 2 * time.Second}
	obs.Since = obs.Started
	decision := r.Decide(status, obs, &cfg, obs.Started)
	if decision.Step != r.Wait {
		t.Fatal(decision)
	}
	if got := r.Decide(status, obs, &cfg, obs.Started.Add(time.Minute)); got.Step != r.Wait {
		t.Fatal("timer certified old sample", got)
	}
	obs.Started = obs.Started.Add(3 * time.Second)
	if got := r.Decide(status, obs, &cfg, obs.Started); got.Step != r.Drain {
		t.Fatal(got)
	}
	obs.Since = obs.Started
	if got := r.Decide(status, obs, &cfg, obs.Started); got.Step != r.Wait {
		t.Fatal("lost continuous window", got)
	}
}

func TestNoDisruptionOnInsufficientProof(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{
		"unknown", "leader", "two losses", "process", "layout", "foreign", "partial",
		"duplicate", "no baseline",
	} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			status, obs := incident()
			samples := obs.Snapshot.Samples
			switch tc {
			case "unknown":
				samples[3].State = r.Unknown
			case "leader":
				samples[3].State = r.Serving
				samples[0].State = r.Terminal
			case "two losses":
				samples[1].State = r.Terminal
			case "process":
				samples[1].Member.RestartCount++
			case "layout":
				samples[3].LayoutVerified = false
			case "foreign":
				samples[1].CommandID = "external"
				samples[1].CommandState = r.Succeeded
			case "partial":
				obs.Snapshot.Samples = samples[:3]
			case "duplicate":
				samples[3].Member.Pod = samples[1].Member.Pod
			case "no baseline":
				status = &api.ReplicaStatus{}
			}
			if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != r.Hold {
				t.Fatalf("unsafe action %+v", got)
			}
		})
	}
}

func TestPartialAndLateResult(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	action := &api.Action{
		Removing: 3,
		Kind:     r.ScaleDown, ID: "op", Issued: true,
		StartedAt: metav1.NewMicroTime(obs.Since), Deadline: metav1.NewMicroTime(obs.Started.Add(time.Second)),
	}
	status.Pending = action
	action.ExpectedEpoch, action.TargetDigest = "start", r.RosterDigest(status.Admitted[:3])
	status.RouteID = ""
	status.DrainID = "closed"
	samples := obs.Snapshot.Samples
	for i := range 3 {
		samples[i].State = r.Waiting
	}
	now := obs.Started
	cfg := &r.Config{}
	if got := r.Decide(status, obs, cfg, now); got.Step != r.Wait {
		t.Fatal("resend", got)
	}
	for i := range 3 {
		samples[i].State = r.Serving
	}
	if got := r.Decide(status, obs, cfg, now.Add(time.Hour)); got.Step != r.Hold {
		t.Fatal("healthy is not proof", got)
	}
	shrunk(status, &samples[0])
	got := r.Decide(status, obs, cfg, now)
	if got.Step != r.Record || !slices.Equal(got.Completed, []int32{0}) {
		t.Fatal(got)
	}
	action.Completed = got.Completed
	samples[0].CommandID, samples[0].CommandState = "", ""
	for i := 1; i < 3; i++ {
		shrunk(status, &samples[i])
	}
	if step := r.Decide(status, obs, cfg, now.Add(time.Hour)).Step; step != r.Hold {
		t.Fatal("missing live receipt", step)
	}
	shrunk(status, &samples[0])
	if step := r.Decide(status, obs, cfg, now.Add(time.Hour)).Step; step != r.Commit {
		t.Fatal(step)
	}
	samples[1].Member.ContainerID = "other"
	if step := r.Decide(status, obs, cfg, now).Step; step != r.Hold {
		t.Fatal("new container received credit", step)
	}
}

func TestInPlaceRecovery(t *testing.T) {
	t.Parallel()
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprintf("standby-early-%v", early), func(t *testing.T) {
			t.Parallel()
			status, obs := incident()
			cfg := &r.Config{ConfirmWindow: time.Second, ActionTimeout: time.Minute, GrowthTimeout: 5 * time.Minute}
			samples := obs.Snapshot.Samples
			counter := 0
			next := func(want string) {
				t.Helper()
				counter++
				obs.Started = obs.Started.Add(2 * time.Second)
				obs.Published = status.RouteID != ""
				got := r.Decide(status, obs, cfg, obs.Started)
				if got.Step != want {
					t.Fatalf("step %d want %s got %+v checkpoint %+v", counter, want, got, status)
				}
				nextID := fmt.Sprintf("op-%d", counter)
				plan := replay(t, status, obs, cfg, nextID)
				status = plan.Next
				if want != r.Execute && want != r.Launch {
					if plan.Action != "" {
						t.Fatalf("sent %s while staging %s", plan.Action, want)
					}
					return
				}
				if want == r.Launch {
					if plan.Action != r.Launch {
						t.Fatal("standby launch missing")
					}
					return
				}
				if plan.Action != status.Pending.Kind {
					t.Fatalf("action %q for checkpoint %s", plan.Action, status.Pending.Kind)
				}
				switch plan.Action {
				case r.Pause, r.ScaleDown, r.ScaleUp:
					if !status.Pending.Issued {
						t.Fatal("command issued without a checkpoint")
					}
				default:
					if plan.Action == r.Resume {
						if err := r.Finish(status, obs.Snapshot, cfg, nextID, obs.Started); err == nil {
							t.Fatal("published before private proof")
						}
						status.Pending.Issued = true
						status = replay(t, status, obs, cfg, nextID).Next
					}
					if err := r.Finish(status, obs.Snapshot, cfg, nextID, obs.Started); err != nil {
						t.Fatal(err)
					}
				}
			}
			obs.Since = obs.Started.Add(2 * time.Second)
			next(r.Wait)
			next(r.Drain)
			next(r.Execute)
			if status.RouteID != "" || status.DrainID == "" || status.GrowthClaim != "" {
				t.Fatal("failed group waited for admission before closing")
			}
			samples[1].State = r.Waiting
			next(r.Retarget)
			next(r.Execute)
			samples[0].State, samples[2].State = r.Paused, r.Paused
			samples[0].PauseID, samples[2].PauseID = status.Pending.ID, status.Pending.ID
			next(r.Commit)
			next(r.Execute)
			down := status.Pending.ID
			next(r.Wait)
			for i := range 3 {
				shrunk(status, &samples[i])
				samples[i].State = r.Serving
			}
			standby := r.Sample{Member: member(3), State: r.Standby, LayoutVerified: true}
			standby.Member.Pod.UID = "replacement"
			standby.Member.ContainerID = "container-2"
			standby.Member.Instance = ""
			if early {
				samples[3] = standby
			}
			next(r.Commit)
			if status.RouteID != "" || status.Pending.Kind != r.Verify || status.Excluded.Pod.UID != "pod-3" {
				t.Fatal("unverified admission")
			}
			next(r.Execute)
			next(r.Execute)
			if status.RouteID == "" || status.GrowthClaim != "" || len(status.Admitted) != 3 {
				t.Fatal("service not restored")
			}
			if !early {
				next(r.Replace)
				samples[3] = r.Sample{State: r.Missing, Member: api.Member{Slot: 3}}
				next(r.Wait)
				samples[3] = standby
				next(r.Commit)
			}
			next(r.Reserve)
			if status.RouteID == "" {
				t.Fatal("traffic interrupted before growth admission")
			}
			next(r.Drain)
			next(r.Execute)
			next(r.Execute)
			up := status.Pending.ID
			if up == down || status.Pending.Kind != r.ScaleUp {
				t.Fatal("reused shrink request")
			}
			for i := range 3 {
				samples[i].CommandID = up
				samples[i].CommandState = r.Running
			}
			next(r.Wait)
			for i := range 3 {
				samples[i].Prepared, samples[i].TargetDigest = true, status.Pending.TargetDigest
			}
			samples[0].TargetDigest = "another-roster"
			next(r.Wait)
			samples[0].TargetDigest = status.Pending.TargetDigest
			next(r.Launch)
			samples[3].Member.Instance = up
			samples[3].State = r.Serving
			for i := range 3 {
				shrunk(status, &samples[i])
			}
			samples[3].MembershipEpoch, samples[3].RosterDigest = up, "wrong"
			next(r.Hold)
			samples[3].RosterDigest = status.Pending.TargetDigest
			next(r.Commit)
			next(r.Execute)
			next(r.Execute)
			if status.RouteID == "" || status.Excluded != nil || len(status.Admitted) != 4 ||
				status.Admitted[3].Pod.UID != "replacement" || status.LastCommandID != up || status.GrowthClaim != "" {
				t.Fatal("missing full capacity")
			}
			next(r.Ready)
		})
	}
}

func TestWithdrawRequiresFreshTerminalEvidence(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	cfg := r.Config{ConfirmWindow: 2 * time.Second, ActionTimeout: time.Minute}
	obs.Snapshot.Samples[1].State = r.Terminal
	obs.Started = obs.Since
	if got := r.Decide(status, obs, &cfg, obs.Started.Add(time.Minute)); got.Step == r.Withdraw {
		t.Fatal("aged one observation into a withdrawal")
	}
	obs.Started = obs.Since.Add(cfg.ConfirmWindow)
	got := r.Decide(status, obs, &cfg, obs.Started)
	if got.Step != r.Withdraw {
		t.Fatalf("kept route after two losses: %+v", got)
	}
	if err := r.Stage(status, obs, &got, &cfg, "close", obs.Started); err != nil {
		t.Fatal(err)
	}
	if a := status.Pending; a == nil || a.Kind != r.Withdraw || a.OfferID != "initial" ||
		a.ID != "close" || status.RouteID != "initial" || len(a.Joining) != 0 {
		t.Fatal("withdrawal lost its exact authority")
	}
	// Closing that exact offer remains safe if policy or engine reads disappear.
	again := replay(t, status, r.Observation{Started: obs.Started.Add(time.Hour)}, nil, "later")
	if again.Action != r.Withdraw || again.Next.Pending.OfferID != "initial" || again.Next.Pending.ID != "close" {
		t.Fatal("lost authority to close the recorded offer", again)
	}
	if err := r.Finish(status, nil, &cfg, "later", obs.Started); err != nil {
		t.Fatal(err)
	}
	obs.Snapshot.Samples[1].State = r.Serving
	obs.Snapshot.Samples[3].State = r.Serving
	if got := r.Decide(status, obs, &cfg, obs.Started); got.Step != r.Hold {
		t.Fatal("withdrew verified route then readmitted without reconstruction", got)
	}
}

func TestFaultRacesIssuedPause(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	status.RouteID, status.DrainID = "", "closed"
	status.Pending = &api.Action{
		Removing:      3,
		ExpectedEpoch: "start", TargetDigest: status.RosterDigest, Kind: r.Pause, ID: "pause", Issued: true,
		Participants: []int32{0, 1}, StartedAt: metav1.NewMicroTime(obs.Since),
		Deadline: metav1.NewMicroTime(obs.Started.Add(time.Minute)),
	}
	samples := obs.Snapshot.Samples
	samples[0].State, samples[2].State = r.Paused, r.Waiting
	for _, tc := range []struct{ state, step string }{
		{r.Serving, r.Wait}, {r.Unknown, r.Hold}, {r.Terminal, r.Hold}, {r.Waiting, r.Wait}, {r.Paused, r.Wait},
	} {
		samples[1].State = tc.state
		if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != tc.step {
			t.Errorf("issued pause participant %s: got %s, want %s", tc.state, got.Step, tc.step)
		}
	}
	samples[1].State = r.Waiting
	samples[0].PauseID, samples[1].PauseID = "pause", "pause"
	if d := r.Decide(status, obs, &r.Config{}, obs.Started); d.Step != r.Commit {
		t.Fatal(d)
	}
	samples[2].State = r.Serving
	if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != r.Hold {
		t.Fatal("resumed unpaused survivor", got)
	}
}

func TestDiagnosisCannotAuthorizeACommand(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{r.Pause, r.ScaleDown} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			status, obs := incident()
			status.RouteID, status.DrainID = "", "drain"
			status.Pending = &api.Action{
				Removing: 3,
				Kind:     kind, ID: "action", ExpectedEpoch: "start", TargetDigest: r.RosterDigest(status.Admitted[:3]),
				StartedAt: metav1.NewMicroTime(obs.Since), Deadline: metav1.NewMicroTime(obs.Started.Add(time.Minute)),
			}
			for i := range 3 {
				obs.Snapshot.Samples[i].State = r.Waiting
			}
			if kind == r.Pause {
				status.Pending.TargetDigest = status.RosterDigest
			}
			sample := &obs.Snapshot.Samples[1]
			sample.State = r.Diagnosing
			if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != r.Wait || got.Reason != "AwaitingDiagnosis" {
				t.Fatalf("unissued %s: %+v", kind, got)
			}
			got := r.Decide(status, obs, &r.Config{}, status.Pending.Deadline.Time)
			if got.Step != r.Hold || got.Reason != "DiagnosisTimedOut" {
				t.Fatal(got)
			}
			if kind == r.Pause {
				status.Pending.Issued = true
				status.Pending.Participants = []int32{0}
				if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != r.Wait || got.Reason != "AwaitingDiagnosis" {
					t.Fatalf("issued pause: %+v", got)
				}
			}
			sample.State = r.Waiting
			for _, slot := range []int{1, 2, -1} {
				sample.SuspectWorker = slot
				if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != r.Hold || got.Reason != "ConflictingDiagnosis" {
					t.Fatalf("suspect %d: %+v", slot, got)
				}
			}
			sample.SuspectWorker = 3
			want := r.Execute
			if kind == r.Pause {
				obs.Snapshot.Samples[0].PauseID = "action"
				want = r.Commit
			}
			if got := r.Decide(status, obs, &r.Config{}, obs.Started); got.Step != want {
				t.Fatal(got)
			}
		})
	}
}

func TestCompletedResizeNeedsHealthyPeers(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	status.Pending = &api.Action{
		Removing: 3,
		Kind:     r.ScaleDown, ID: "op", Issued: true, ExpectedEpoch: "start", TargetDigest: r.RosterDigest(status.Admitted[:3]),
		StartedAt: metav1.NewMicroTime(obs.Since), Deadline: metav1.NewMicroTime(obs.Started.Add(time.Second)),
	}
	status.RouteID, status.DrainID = "", "closed"
	for i := range 3 {
		sample := &obs.Snapshot.Samples[i]
		shrunk(status, sample)
	}
	obs.Snapshot.Samples[1].State = r.Waiting
	cfg := &r.Config{ConfirmWindow: time.Second}
	got := r.Decide(status, obs, cfg, obs.Started)
	if got.Step != r.Record || !slices.Equal(got.Completed, []int32{0, 1, 2}) {
		t.Fatal(got)
	}
	status.Pending.Completed = got.Completed
	if d := r.Decide(status, obs, cfg, obs.Started); d.Step != r.Wait || d.Reason != "AwaitingHealthyMembers" {
		t.Fatal(d)
	}
	if d := r.Decide(status, obs, cfg, obs.Started.Add(time.Minute)); d.Step != r.Hold || d.Reason != "UnhealthyAfterResize" {
		t.Fatal(d)
	}
	obs.Snapshot.Samples[1].State = r.Serving
	if d := r.Decide(status, obs, cfg, obs.Started.Add(time.Minute)); d.Step != r.Commit {
		t.Fatal(d)
	}
}

func TestWithdrawWithIncompletePeerStatus(t *testing.T) {
	t.Parallel()
	cfg := r.Config{ConfirmWindow: time.Second}
	for _, fault := range []string{"leader", "two workers", "foreign", "worker", "unverified", "changed"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			status, obs := incident()
			obs.Snapshot.Samples[1].State = r.Unknown
			want := r.Withdraw
			switch fault {
			case "leader":
				obs.Snapshot.Samples[0].State = r.Terminal
			case "two workers":
				obs.Snapshot.Samples[2].State = r.Terminal
			case "foreign":
				obs.Snapshot.Samples[0].State = r.Terminal
				obs.Snapshot.Samples[1].State = r.Serving
				obs.Snapshot.Samples[1].CommandID = "unknown"
			case "worker":
				want = r.Hold
			case "unverified":
				obs.Snapshot.Samples[0].State = r.Terminal
				obs.Snapshot.Samples[0].LayoutVerified = false
				want = r.Hold
			case "changed":
				obs.Snapshot.Samples[0].State = r.Terminal
				obs.Snapshot.Samples[0].Member.Instance = "new"
				want = r.Hold
			}
			if d := r.Decide(status, obs, &cfg, obs.Started); d.Step != want {
				t.Fatal(d)
			}
		})
	}
}

func TestTerminalSlotDuringGrowthPreflight(t *testing.T) {
	t.Parallel()
	status, obs := incident()
	status.Excluded = &status.Admitted[3]
	status.Admitted = status.Admitted[:3]
	status.GrowthClaim = api.GrowthPending
	checkpoint(status, obs.Snapshot.Samples)
	cfg := &r.Config{ConfirmWindow: time.Second, ActionTimeout: time.Minute, GrowthTimeout: 2 * time.Minute}
	decision := r.Decide(status, obs, cfg, obs.Started)
	if decision.Step != r.Replace {
		t.Fatal(decision)
	}
	if err := r.Stage(status, obs, &decision, cfg, "replace", obs.Started); err != nil {
		t.Fatal(err)
	}
	if status.GrowthClaim != "" {
		t.Fatal("the replacement held a provisional growth claim")
	}
	if got := r.Decide(status, obs, cfg, obs.Started); got.Step != r.Execute {
		t.Fatal(got)
	}
}

func TestShrinkRejectsAmbiguousReplacement(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"name", "uid", "container", "instance", "command", "outcome"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			status, obs := incident()
			cfg := &r.Config{ConfirmWindow: time.Second, ActionTimeout: time.Minute}
			decision := r.Decide(status, obs, cfg, obs.Started)
			if err := r.Stage(status, obs, &decision, cfg, "drain", obs.Started); err != nil {
				t.Fatal(err)
			}
			sample := &obs.Snapshot.Samples[3]
			old := sample.Member
			*sample = r.Sample{State: r.Unknown, Member: api.Member{Slot: 3, Pod: api.Ref{Name: old.Pod.Name, UID: "new"}}}
			switch field {
			case "name":
				sample.Member.Pod.Name = "other"
			case "uid":
				sample.Member.Pod.UID = old.Pod.UID
			case "container":
				sample.Member.ContainerID = old.ContainerID
			case "instance":
				sample.Member.Instance = "unexpected"
			case "command":
				sample.CommandID = "unrelated"
			case "outcome":
				sample.CommandState = r.Running
			}
			if got := r.Decide(status, obs, cfg, obs.Started); got.Step != r.Hold && got.Step != r.Withdraw {
				t.Fatal("advanced without a distinct unstarted replacement", got)
			}
		})
	}
}

func TestInvalidCheckpointCannotAdvance(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"claim without standby", "drain on closed route", "receipts before issue", "issued verification", "wrong admission",
		"pending without exclusion", "invalid withdrawal", "missing member",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st, obs := incident()
			cfg := &r.Config{ConfirmWindow: time.Second, ActionTimeout: time.Minute}
			st.RouteID, st.DrainID = "", "closed"
			action := &api.Action{
				Kind: r.ScaleDown, ID: "resize", Removing: 3, StartedAt: metav1.NewMicroTime(obs.Since),
				Deadline: metav1.NewMicroTime(obs.Since.Add(time.Minute)),
			}
			st.Pending = action
			switch name {
			case "claim without standby":
				st.RouteID, st.DrainID, st.GrowthClaim, st.Pending = "open", "", api.GrowthAdmitted, nil
				obs.Snapshot.Samples[3].State = r.Serving
			case "pending without exclusion":
				st.RouteID, st.DrainID, st.GrowthClaim, st.Pending = "open", "", api.GrowthPending, nil
			case "invalid withdrawal":
				action.Kind, action.Removing, action.OfferID, action.Issued = r.Withdraw, 0, "offer", true
			case "missing member":
				st.Size = 5
			case "drain on closed route":
				action.Kind = r.Drain
			case "receipts before issue":
				action.Completed = []int32{0}
				for i := range 3 {
					obs.Snapshot.Samples[i].State = r.Paused
				}
			case "issued verification":
				action.Kind, action.Removing, action.Issued = r.Verify, 0, true
				obs.Snapshot.Samples[3].State = r.Serving
			case "wrong admission":
				st.LeaderPodUID = "other-leader"
				for i := range 3 {
					obs.Snapshot.Samples[i].State = r.Paused
				}
			}
			obs.Published = true
			plan, err := r.Plan(st, obs, cfg, obs.Started, "unused")
			if err != nil || !plan.Blocked || plan.Reason != "InvalidCheckpoint" || plan.Action != "" ||
				r.ServingRoute(st) || !bytes.Equal(wire(t, st), wire(t, plan.Next)) {
				t.Fatalf("inconsistent checkpoint advanced: %+v, %v", plan, err)
			}
		})
	}
}
