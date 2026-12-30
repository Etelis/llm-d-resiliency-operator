// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type nativeEvidence struct {
	*pair
	masked    bool
	completed string
	verified  bool
}

func (driver *nativeEvidence) Plan(in r.Input) r.Decision {
	st := in.State
	if st.Pending != nil && st.Pending.Kind == r.Command && driver.completed != st.Pending.ID {
		return r.Decision{Kind: r.Wait}
	}
	if driver.masked && len(st.Admitted) == 2 {
		return r.Decision{Kind: r.Ready, Admitted: st.Admitted[:1], Excluded: &st.Admitted[1], State: `{"masked":true}`}
	}
	if in.Snapshot.Samples[1].State == r.Serving {
		return r.Decision{
			Kind:     r.Ready,
			Admitted: []api.Member{st.Admitted[0], in.Snapshot.Samples[1].Member}, State: `{"masked":false}`,
		}
	}
	return driver.pair.Plan(in)
}

func (driver *nativeEvidence) Verify(context.Context, r.Input, []api.Member) error {
	if !driver.verified {
		return errRejected
	}
	return nil
}

func TestCommandRequiresExecutor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, "", 1)
		// Expose the same planner without the optional command capability.
		test.rec.Engines["test"] = struct{ r.Plugin }{test}
		test.tick(t)
		time.Sleep(2 * time.Second)
		st := test.tick(t).Replicas[0]
		blocked := meta.FindStatusCondition(st.Conditions, "Blocked")
		if blocked == nil || blocked.Status != "True" || blocked.Reason != "CommandUnsupported" ||
			st.Pending != nil || st.IncidentDeadline != nil || st.GrowthClaim != "" || test.calls[0].Load() != 0 {
			t.Fatalf("unsupported command changed recovery state: %+v", st)
		}
	})
}

func TestRemovalCompletionAfterDeparture(t *testing.T) {
	for _, scenario := range []string{"gone", "closed-successor", "active-successor", "unconfirmed"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newReplicas(t, "", 1)
				test.tick(t)
				time.Sleep(2 * time.Second)
				before := test.tick(t).Replicas[0]
				if before.Pending == nil || before.Pending.Removing != 1 || !before.Pending.Issued {
					t.Fatal("missing removal")
				}
				test.restart()
				driver := &nativeEvidence{pair: test, masked: true, verified: true, completed: before.Pending.ID}
				test.rec.Engines["test"] = driver
				ep := &test.targets[0].Endpoints[1]
				ep.Member.Pod.UID = "successor"
				ep.Ports = ""
				switch scenario {
				case "gone":
					*ep = r.Endpoint{Member: api.Member{Slot: 1}, Absent: true}
				case "active-successor":
					ep.Ports = "8000"
				case "unconfirmed":
					driver.completed = "other"
				}
				test.samples[0].Samples[1] = r.Sample{Member: ep.Member, State: r.Missing}
				after := test.tick(t).Replicas[0]
				if scenario == "gone" || scenario == "closed-successor" {
					if after.Pending != nil || after.Excluded == nil || *after.Excluded != before.Admitted[1] ||
						len(after.Admitted) != 1 || after.VerifiedAt == nil {
						t.Fatalf("lost confirmed removal: %+v", after)
					}
				} else if after.Pending == nil || after.Excluded != nil || after.VerifiedAt != nil {
					t.Fatal("accepted ambiguous command completion or foreign metadata")
				}
				if test.routes[0].Load() != 0 || test.calls[0].Load() != 1 {
					t.Fatal("touched successor or replayed command")
				}
			})
		})
	}
}

func TestAutonomousRecoveryRequiresIndependentProof(t *testing.T) {
	for _, scenario := range []string{"valid", "same-id", "same-count", "new-uid", "unverified", "no-mask", "command"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newReplicas(t, "", 1)
				driver := &nativeEvidence{pair: test, masked: true, verified: true}
				test.rec.Engines["test"] = driver
				ep := &test.targets[0].Endpoints[1]
				old := ep.Member
				ep.Ports = ""
				ep.Member.RestartCount++
				ep.Member.ContainerID = "new"
				state := r.Serving
				switch scenario {
				case "same-id":
					ep.Member.ContainerID = old.ContainerID
				case "same-count":
					ep.Member.RestartCount = old.RestartCount
				case "new-uid":
					ep.Member.Pod.UID = "other"
				case "unverified":
					driver.verified = false
				case "no-mask":
					driver.masked = false
				case "command":
					driver.masked = false
					state = r.Terminal
				}
				test.samples[0].Samples[1] = r.Sample{Member: ep.Member, State: state}
				initial := test.tick(t).Replicas[0]
				if initial.Excluded != nil || initial.Admitted[1] != old {
					t.Fatal("accepted a single restart observation")
				}
				time.Sleep(2 * time.Second)
				after := test.tick(t).Replicas[0]
				if test.calls[0].Load() != 0 || test.routes[0].Load() != 0 {
					t.Fatal("restart alone authorized a write")
				}
				if scenario != "valid" {
					if after.Excluded != nil || after.Admitted[1] != old || after.VerifiedAt != nil {
						t.Fatal("unsafe identity change")
					}
					return
				}
				if after.Excluded == nil || *after.Excluded != old || len(after.Admitted) != 1 {
					t.Fatal("missing independently verified exclusion")
				}
				driver.masked, driver.verified = false, false
				if test.tick(t).Replicas[0].Excluded == nil || test.routes[0].Load() != 0 {
					t.Fatal("admitted without rejoin verification")
				}
				driver.verified = true
				joined := test.tick(t).Replicas[0]
				if joined.Excluded != nil || joined.Admitted[1] != ep.Member || test.routes[0].Load() != 1 {
					t.Fatal("verified rejoin blocked")
				}
			})
		})
	}
}

func TestFaultInterruptsOnlyPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, "", 1)
		test.samples[0].Samples[1].State = r.Serving
		test.targets[0].Endpoints[0].Ports = ""
		before := test.tick(t).Replicas[0]
		if before.Pending == nil || before.Pending.Kind != r.Publish {
			t.Fatal("missing partial publication")
		}
		test.samples[0].Samples[1].State = r.Terminal
		if test.tick(t).Replicas[0].Pending == nil {
			t.Fatal("single sample canceled publication")
		}
		time.Sleep(2 * time.Second)
		interrupted := test.tick(t).Replicas[0]
		if interrupted.Pending != nil || !interrupted.IncidentDeadline.Equal(before.IncidentDeadline) ||
			interrupted.AttemptsRemaining != before.AttemptsRemaining || test.calls[0].Load() != 0 || test.routes[0].Load() != 1 ||
			meta.FindStatusCondition(interrupted.Conditions, "Blocked").Reason != "PublicationInterrupted" {
			t.Fatal("did not persist a separate cancellation with the original budget")
		}
		issued := test.tick(t).Replicas[0]
		if issued.Pending == nil || issued.Pending.Kind != r.Command || test.calls[0].Load() != 1 {
			t.Fatal("no fresh dispatch")
		}
		time.Sleep(3 * time.Second)
		after := test.tick(t).Replicas[0]
		if after.Pending == nil || after.Pending.ID != issued.Pending.ID || test.calls[0].Load() != 1 {
			t.Fatal("superseded issued command")
		}
	})
}

func TestExpiredPublishObservesConvergenceOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, "", 1)
		test.samples[0].Samples[1].State = r.Serving
		test.targets[0].Endpoints[1].Ports = ""
		test.tick(t)
		time.Sleep(7 * time.Minute)
		if test.tick(t).Replicas[0].Pending == nil || test.routes[0].Load() != 1 {
			t.Fatal("replayed expired publication")
		}
		test.targets[0].Endpoints[1].Ports = "8000"
		row := test.tick(t).Replicas[0]
		if row.Pending != nil || row.VerifiedAt == nil || test.routes[0].Load() != 1 {
			t.Fatal("failed to recognize verified convergence")
		}
	})
}

type rejoinEvidence struct{ *pair }

func (driver *rejoinEvidence) Plan(in r.Input) r.Decision {
	plan := r.Decision{Kind: r.Ready}
	for _, sample := range in.Snapshot.Samples {
		plan.Admitted = append(plan.Admitted, sample.Member)
	}
	return plan
}

func (driver *rejoinEvidence) Verify(context.Context, r.Input, []api.Member) error {
	switch driver.fail {
	case "verify":
		return errRejected
	case "changed-during-verify":
		driver.targets[0].Endpoints[1].ResourceVersion = "later"
	}
	return nil
}

func TestInPlaceHeadlessRejoin(t *testing.T) {
	for _, scenario := range []string{
		"valid", "verify", "changed-during-verify", "missing", "stale", "manager-change", "different-uid",
		"address", "leader", "partial", "published", "no-count", "no-id", "old-port", "new-port", "other-port",
	} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				test := newReplicas(t, "", 1)
				test.fail = scenario
				driver := &rejoinEvidence{test}
				test.rec.Engines["test"] = driver
				group, _, err := test.Load(t.Context(), test.key)
				if err != nil {
					t.Fatal(err)
				}
				ep := &test.targets[0].Endpoints[1]
				old := &group.Status.Replicas[0].Admitted[1]
				old.Address, old.Port = ep.IP, 0
				ep.Member, ep.Ports = *old, ""
				ep.Member.RestartCount++
				ep.Member.ContainerID = "after"
				sample := &test.samples[0].Samples[1]
				sample.State = r.Serving
				switch scenario {
				case "missing":
					ep.PortsSet = false
				case "different-uid":
					ep.Member.Pod.UID = "new"
				case "address":
					ep.IP, ep.Member.Address = "127.0.0.2", "127.0.0.2"
				case "leader":
					test.targets[0].Endpoints[0].Member.ContainerID = "other"
					test.samples[0].Samples[0].Member = test.targets[0].Endpoints[0].Member
				case "partial":
					sample.State = r.Unknown
				case "published":
					ep.Ports = "8000"
				case "no-count":
					ep.Member.RestartCount = old.RestartCount
				case "no-id":
					ep.Member.ContainerID = ""
				case "old-port":
					old.Port = 8000
				case "new-port":
					ep.Member.Port, ep.Ports = 8000, "8000"
				case "other-port":
					test.samples[0].Samples[0].Member.Port = 8080
					test.targets[0].Endpoints[0].Ports = "8080"
				}
				sample.Member = ep.Member
				if err := test.store.Status().Update(t.Context(), group); err != nil {
					t.Fatal(err)
				}
				if row := test.tick(t).Replicas[0]; row.VerifiedAt != nil || row.Admitted[1] != *old {
					t.Fatal("single restart observation accepted")
				}
				if scenario == "manager-change" {
					test.restart()
					test.rec.Engines["test"] = driver
				}
				if scenario == "stale" {
					time.Sleep(2 * time.Minute)
				}
				time.Sleep(2 * time.Second)
				row := test.tick(t).Replicas[0]
				if row.Pending != nil || row.Excluded != nil || test.routes[0].Load() != 0 || test.calls[0].Load() != 0 {
					t.Fatal("restart changed routing or authorized a command")
				}
				if scenario == "valid" {
					if row.VerifiedAt == nil || row.Admitted[1] != ep.Member {
						t.Fatal("verified headless worker restart was blocked")
					}
				} else if row.VerifiedAt != nil || row.Admitted[1] != *old {
					t.Fatal("unproven restart changed the checkpoint")
				}
			})
		})
	}
}

func TestReadyCannotForgetRecordedPort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test := newReplicas(t, "", 1)
		test.rec.Engines["test"] = &rejoinEvidence{test}
		test.samples[0].Samples[1].State = r.Serving
		test.samples[0].Samples[1].Member.Port = 0
		row := test.tick(t).Replicas[0]
		if row.Admitted[1].Port != 8000 || row.Pending != nil || row.VerifiedAt != nil || test.routes[0].Load() != 0 {
			t.Fatal("lost authority to withdraw a previously published port")
		}
	})
}
