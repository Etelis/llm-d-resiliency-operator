// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type roundTrip func(*http.Request) (int, string)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	code, body := fn(req)
	if code == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

const completion = `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`

type fakeRank struct {
	status, fault, ft, id string
	health                int
	raw                   string
}

type sent struct {
	Rank        int
	Instruction string         `json:"instruction"`
	Params      map[string]any `json:"params"`
	ID          string         `json:"request_id"`
}

// fleet imitates the fault tolerance API of vLLM: a pause makes a healthy rank
// unhealthy, and a recovery finishes when every unhealthy rank has the request.
type fleet struct {
	mu        sync.Mutex
	ranks     []fakeRank
	posts     []sent
	keys      map[string]bool
	drop      map[int]bool
	receipt   string
	hold      bool
	completed string
}

func newFleet(size int) *fleet {
	f := &fleet{ranks: make([]fakeRank, size), keys: map[string]bool{}, drop: map[int]bool{}, completed: completion}
	for i := range f.ranks {
		f.ranks[i] = fakeRank{status: "healthy", health: 200}
	}
	return f
}

//nolint:gocritic // The status code and body need no names.
func (f *fleet) serve(req *http.Request) (int, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	index, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "192.0.2."))
	if err != nil || req.URL.Port() != "8000" || index >= len(f.ranks) {
		return 0, ""
	}
	f.keys[req.Header.Get("Authorization")] = true
	rank := &f.ranks[index]
	switch req.Method + " " + req.URL.Path {
	case "GET /health":
		return rank.health, ""
	case "GET /v1/fault_tolerance/status":
		if rank.raw != "" {
			return 200, rank.raw
		}
		if rank.status == "" {
			return 0, ""
		}
		return 200, fmt.Sprintf(`{"schema_version":1,"total_engines":1,"engines":[{"id":%d,"status":%q,`+
			`"fault_info":%q,"ft_state":%q,"last_ft_request_id":%q}]}`, index, rank.status, rank.fault, rank.ft, rank.id)
	case "POST /v1/completions":
		return 200, f.completed
	case "POST /v1/fault_tolerance/apply":
		return f.apply(index, req.Body)
	}
	return 404, ""
}

//nolint:gocritic // The status code and body need no names.
func (f *fleet) apply(index int, body io.Reader) (int, string) {
	post := sent{Rank: index}
	if json.NewDecoder(body).Decode(&post) != nil {
		return 400, ""
	}
	f.posts = append(f.posts, post)
	if f.drop[index] {
		return 0, ""
	}
	id := post.ID
	if f.receipt != "" {
		id = f.receipt
	}
	reply := fmt.Sprintf(`{"message":"accepted","request_id":%q}`, id)
	rank := &f.ranks[index]
	if post.Instruction == "pause" {
		rank.status, rank.fault = "unhealthy", "FaultTolerancePause"
		return 202, reply
	}
	rank.ft, rank.id = "recovering", post.ID
	waiting := slices.ContainsFunc(f.ranks, func(other fakeRank) bool {
		return other.status == "unhealthy" && other.ft != "recovering"
	})
	if !waiting && !f.hold {
		for i := range f.ranks {
			if f.ranks[i].ft == "recovering" {
				f.ranks[i] = fakeRank{status: "healthy", health: 200}
			}
		}
	}
	return 202, reply
}

//nolint:gocritic // Literals read best as values.
func (f *fleet) set(index int, rank fakeRank) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rank.health == 0 {
		rank.health = 200
	}
	f.ranks[index] = rank
}

func options(t *testing.T) *vllm.Options {
	t.Helper()
	secret := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(secret, []byte("test-only"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &vllm.Options{
		APIPort: 8000, StorePort: 29600, Timeout: time.Second, PauseTimeout: time.Second, RanksPerPod: 1, APIKeyFile: secret,
	}
}

func runtimeFor(t *testing.T, opts *vllm.Options, enabled bool, server roundTrip) *vllm.Runtime {
	t.Helper()
	driver, err := vllm.NewRuntime(opts, enabled, func(http.RoundTripper) http.RoundTripper { return server })
	if err != nil {
		t.Fatal(err)
	}
	return driver
}

type replica struct {
	t      *testing.T
	fleet  *fleet
	driver *vllm.Runtime
	target *r.Target
	state  *api.ReplicaStatus
	count  int
}

func newReplica(t *testing.T, size int) *replica {
	t.Helper()
	f := newFleet(size)
	rep := &replica{
		t: t, fleet: f, driver: runtimeFor(t, options(t), true, f.serve), state: &api.ReplicaStatus{},
		target: &r.Target{Engine: "vllm", Model: "model", Recover: true},
	}
	for i := range size {
		name := fmt.Sprintf("pod-%d", i)
		rep.target.Endpoints = append(rep.target.Endpoints, r.Endpoint{
			IP: fmt.Sprintf("192.0.2.%d", i),
			Member: api.Member{
				Slot: int32(i), Pod: api.Ref{Name: name, UID: types.UID(name)}, //nolint:gosec // Test sizes are small.
				Address: fmt.Sprintf("192.0.2.%d", i), ContainerID: "container-" + name,
			},
		})
	}
	return rep
}

func (rep *replica) input(confirmed bool) r.Input {
	rep.t.Helper()
	return r.Input{
		Target: rep.target, State: rep.state.DeepCopy(), Confirmed: confirmed,
		Snapshot: rep.driver.Observe(rep.t.Context(), rep.target),
	}
}

func (rep *replica) plan(kind, reason string) r.Decision {
	rep.t.Helper()
	plan := rep.driver.Plan(rep.input(true))
	if plan.Kind != kind || plan.Reason != reason {
		rep.t.Fatalf("decision %+v, want %s %s", plan, kind, reason)
	}
	return plan
}

// step carries out one decision the way the shared controller does.
func (rep *replica) step(kind, reason string) error {
	rep.t.Helper()
	plan := rep.plan(kind, reason)
	switch kind {
	case r.Ready:
		if err := rep.driver.Verify(rep.t.Context(), rep.input(true), plan.Admitted); err != nil {
			rep.t.Fatal(err)
		}
		rep.state.Admitted, rep.state.Excluded, rep.state.EngineState = plan.Admitted, plan.Excluded, plan.State
		rep.state.Pending = nil
	case r.Commit:
		if plan.State == "" || rep.state.Pending == nil {
			rep.t.Fatalf("commit without progress: %+v", plan)
		}
		rep.state.EngineState, rep.state.Pending = plan.State, nil
	case r.Command:
		if again := rep.driver.Plan(rep.input(true)); !reflect.DeepEqual(plan, again) {
			rep.t.Fatalf("unstable command\n%+v\n%+v", plan, again)
		}
		rep.count++
		rep.state.Pending = pendingFor(&plan, fmt.Sprintf("action-%d", rep.count))
		return rep.driver.Dispatch(rep.t.Context(), rep.input(true))
	}
	return nil
}

func (rep *replica) must(kind, reason string) {
	rep.t.Helper()
	if err := rep.step(kind, reason); err != nil {
		rep.t.Fatal(err)
	}
}

func (rep *replica) lose(slot int) {
	rep.target.Endpoints[slot].Terminal = true
	rep.fleet.set(slot, fakeRank{})
}

func pendingFor(plan *r.Decision, id string) *api.Action {
	return &api.Action{
		ID: id, Kind: plan.Kind, Issued: true, Payload: plan.Payload, Removing: plan.Removing,
		StartedAt: metav1.NewMicroTime(time.Now()), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
	}
}

func admitted(t *testing.T, size int) *replica {
	t.Helper()
	rep := newReplica(t, size)
	rep.must(r.Ready, "ServingFull")
	return rep
}

func TestObservedStates(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		rank fakeRank
		want string
	}{
		"healthy":             {fakeRank{status: "healthy"}, r.Serving},
		"engine exited":       {fakeRank{status: "dead"}, r.Terminal},
		"cached healthy":      {fakeRank{status: "healthy", health: 503}, r.Terminal},
		"health error":        {fakeRank{status: "healthy", health: 500}, r.Unknown},
		"faulted":             {fakeRank{status: "unhealthy", fault: "RuntimeError"}, r.Waiting},
		"paused":              {fakeRank{status: "unhealthy", fault: "FaultTolerancePause"}, r.Paused},
		"diagnosing":          {fakeRank{status: "diagnosing"}, r.Diagnosing},
		"unreachable":         {fakeRank{}, r.Unknown},
		"unknown status":      {fakeRank{status: "resizing"}, r.Unknown},
		"unknown recovery":    {fakeRank{status: "healthy", ft: "joining", id: "a"}, r.Unknown},
		"oversized ID":        {fakeRank{status: "unhealthy", ft: "failed", id: strings.Repeat("a", 129)}, r.Unknown},
		"healthy recovering":  {fakeRank{status: "healthy", ft: "recovering", id: "a"}, r.Unknown},
		"healthy failed":      {fakeRank{status: "healthy", ft: "failed", id: "a"}, r.Unknown},
		"healthy completed":   {fakeRank{status: "healthy", ft: "completed", id: "a"}, r.Unknown},
		"unhealthy completed": {fakeRank{status: "unhealthy", ft: "completed", id: "a"}, r.Unknown},
		"dead completed":      {fakeRank{status: "dead", ft: "completed", id: "a"}, r.Unknown},
		"state without ID":    {fakeRank{status: "unhealthy", ft: "failed"}, r.Unknown},
		"ID without state":    {fakeRank{status: "healthy", id: "a"}, r.Unknown},
		"failed exit":         {fakeRank{status: "dead", ft: "failed", id: "a"}, r.Terminal},
		"another rank":        {fakeRank{raw: `{"schema_version":1,"engines":[{"id":3,"status":"dead"}]}`}, r.Unknown},
		"unsupported schema":  {fakeRank{raw: `{"schema_version":2,"engines":[{"id":1,"status":"dead"}]}`}, r.Unknown},
		"several ranks": {fakeRank{raw: `{"schema_version":1,"total_engines":2,"engines":[{"id":1,"status":"dead"},` +
			`{"id":2,"status":"healthy"}]}`}, r.Unknown},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := newReplica(t, 3)
			rep.fleet.set(1, tc.rank)
			snap := rep.input(false).Snapshot
			if snap.Samples[1].State != tc.want || snap.Samples[0].State != r.Serving ||
				snap.Samples[1].Member != rep.target.Endpoints[1].Member {
				t.Fatalf("%+v", snap.Samples)
			}
		})
	}
	rep := newReplica(t, 3)
	rep.target.Endpoints[1] = r.Endpoint{Member: api.Member{Slot: 1}, Absent: true}
	rep.target.Endpoints[2].Terminal = true
	snap := rep.input(false).Snapshot
	if snap.Expected != 3 || snap.Samples[1].State != r.Missing || snap.Samples[2].State != r.Terminal {
		t.Fatalf("%+v", snap.Samples)
	}
}

func TestCredentialStaysWithRecoverableTargets(t *testing.T) {
	t.Parallel()
	for _, recoverable := range []bool{true, false} {
		rep := newReplica(t, 2)
		rep.target.Recover = recoverable
		rep.input(false)
		want := map[string]bool{"": !recoverable, "Bearer test-only": recoverable}
		if rep.fleet.keys[""] != want[""] || rep.fleet.keys["Bearer test-only"] != want["Bearer test-only"] {
			t.Errorf("recover=%t sent %v", recoverable, rep.fleet.keys)
		}
	}
}

func TestShrinkAfterConfirmedLoss(t *testing.T) {
	t.Parallel()
	for name, replaced := range map[string]bool{"lost Pod stays": false, "successor appears": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 4)
			lost := rep.state.Admitted[2]
			rep.lose(2)
			rep.fleet.set(3, fakeRank{status: "unhealthy", fault: "RuntimeError"})
			if plan := rep.driver.Plan(rep.input(false)); plan.Kind != r.Wait || plan.Reason != "ConfirmingLoss" {
				t.Fatalf("acted on one observation: %+v", plan)
			}
			rep.must(r.Command, "PausingSurvivors")
			rep.must(r.Commit, "CommandSettled")
			rep.must(r.Command, "RemovingLostRank")
			if replaced {
				ep := &rep.target.Endpoints[2]
				ep.Terminal, ep.Member.Pod.UID, ep.Member.ContainerID = false, "successor", "container-successor"
				rep.fleet.set(2, fakeRank{status: "healthy"})
			}
			rep.must(r.Ready, "ServingReduced")
			if rep.state.Excluded == nil || *rep.state.Excluded != lost || len(rep.state.Admitted) != 3 ||
				rep.state.EngineState != `{"version":1,"command":"action-2","removed":[2]}` {
				t.Fatalf("%+v", rep.state)
			}
			want := []sent{
				{0, "pause", map[string]any{}, "action-1"},
				{1, "pause", map[string]any{}, "action-1"},
				{0, "scale_down", map[string]any{"removed_dp_ranks": []any{2.0}}, "action-2"},
				{1, "scale_down", map[string]any{"removed_dp_ranks": []any{2.0}}, "action-2"},
				{3, "scale_down", map[string]any{"removed_dp_ranks": []any{2.0}}, "action-2"},
			}
			slices.SortFunc(rep.fleet.posts, func(a, b sent) int {
				return strings.Compare(a.ID, b.ID)*10 + a.Rank - b.Rank
			})
			if !reflect.DeepEqual(rep.fleet.posts, want) {
				t.Fatalf("requests %+v", rep.fleet.posts)
			}
			// vLLM has no supported way to add a rank, so the replica stays reduced.
			rep.must(r.Ready, "ServingReduced")

			for _, slot := range []int{0, 1, 3} {
				rep.fleet.set(slot, fakeRank{status: "unhealthy", fault: "RuntimeError"})
			}
			rep.must(r.Command, "RetryingEngine")
			rep.must(r.Ready, "ServingReduced")
			if len(rep.fleet.posts) != len(want)+3 {
				t.Fatalf("requests %+v", rep.fleet.posts)
			}
		})
	}
}

func TestRetryKeepsMembership(t *testing.T) {
	t.Parallel()
	rep := admitted(t, 3)
	rep.fleet.set(1, fakeRank{status: "unhealthy", fault: "RuntimeError"})
	rep.must(r.Command, "PausingPeers")
	rep.must(r.Commit, "CommandSettled")
	rep.must(r.Command, "RetryingEngine")
	rep.must(r.Ready, "ServingFull")
	if rep.state.Excluded != nil || len(rep.state.Admitted) != 3 {
		t.Fatalf("%+v", rep.state)
	}
}

func TestPlanHolds(t *testing.T) {
	t.Parallel()
	faulted := fakeRank{status: "unhealthy", fault: "RuntimeError"}
	for reason, tc := range map[string]struct {
		kind  string
		setup func(*replica)
	}{
		"LeaderLost": {r.Block, func(rep *replica) { rep.lose(0) }},
		"AdditionalLoss": {r.Block, func(rep *replica) {
			rep.lose(1)
			rep.lose(2)
		}},
		"NoSurvivor": {r.Block, func(rep *replica) {
			for slot := range 4 {
				rep.lose(slot)
			}
		}},
		// An unreachable rank is not a lost rank.
		"MemberUnreadable": {r.Diagnose, func(rep *replica) { rep.fleet.set(2, fakeRank{}) }},
		"EngineDiagnosing": {r.Diagnose, func(rep *replica) {
			rep.lose(2)
			rep.fleet.set(1, fakeRank{status: "diagnosing"})
		}},
		"ForeignCommand": {r.Block, func(rep *replica) {
			rep.fleet.set(1, fakeRank{status: "unhealthy", ft: "recovering", id: "other"})
		}},
		"MemberIdentityChanged": {r.Block, func(rep *replica) { rep.target.Endpoints[1].Member.ContainerID = "other" }},
		"InvalidEngineState":    {r.Block, func(rep *replica) { rep.state.EngineState = `{"version":1,"extra":true}` }},
		"InvalidCheckpoint":     {r.Block, func(rep *replica) { rep.state.Admitted = rep.state.Admitted[:3] }},
		"EngineMismatch":        {r.Block, func(rep *replica) { rep.target.Engine = "sglang" }},
		"ModelMissing":          {r.Block, func(rep *replica) { rep.target.Model = "" }},
		"ObserveOnly":           {r.Block, func(rep *replica) { rep.target.Recover = false }},
		"InvalidCommand": {r.Block, func(rep *replica) {
			rep.state.Pending = &api.Action{ID: "a", Kind: r.Command, Issued: true, Payload: `{"version":1,"instruction":"scale_up"}`}
		}},
		"RetryingEngine": {r.Command, func(rep *replica) {
			for slot := range 4 {
				rep.fleet.set(slot, faulted)
			}
		}},
	} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 4)
			tc.setup(rep)
			rep.plan(tc.kind, reason)
			if len(rep.fleet.posts) != 0 {
				t.Fatalf("planning sent %+v", rep.fleet.posts)
			}
		})
	}
}

func TestForeignRequestBlocks(t *testing.T) {
	t.Parallel()
	for name, rank := range map[string]fakeRank{
		"another completion": {status: "healthy", ft: "completed", id: "other"},
		"another failure":    {status: "unhealthy", ft: "failed", id: "other"},
		// The last settled request cannot start again without a new command.
		"settled request runs": {status: "unhealthy", ft: "recovering", id: "settled"},
	} {
		rep := admitted(t, 3)
		rep.state.EngineState = `{"version":1,"command":"settled"}`
		rep.fleet.set(1, rank)
		if plan := rep.driver.Plan(rep.input(true)); plan.Kind != r.Block || plan.Reason != "ForeignCommand" {
			t.Errorf("%s: %+v", name, plan)
		}
	}
}

func TestPauseKeepsLastResult(t *testing.T) {
	t.Parallel()
	rep := admitted(t, 3)
	done := fakeRank{status: "healthy"}
	rep.state.EngineState = `{"version":1,"command":"settled"}`
	rep.fleet.set(0, done)
	rep.fleet.set(1, fakeRank{status: "unhealthy", fault: "RuntimeError", ft: "failed", id: "settled"})
	rep.fleet.set(2, done)
	rep.must(r.Command, "PausingPeers")
	rep.must(r.Commit, "CommandSettled")
	rep.plan(r.Command, "RetryingEngine")
}

func TestInitialMembership(t *testing.T) {
	t.Parallel()
	for reason, tc := range map[string]struct {
		kind string
		rank fakeRank
	}{
		"AwaitingInitialMembership": {r.Wait, fakeRank{status: "unhealthy"}},
		"MembershipUnproven":        {r.Block, fakeRank{status: "healthy", ft: "completed", id: "other"}},
		"ServingFull":               {r.Ready, fakeRank{status: "healthy"}},
	} {
		rep := newReplica(t, 2)
		rep.fleet.set(1, tc.rank)
		rep.plan(tc.kind, reason)
	}
	newReplica(t, 1).plan(r.Block, "UnsupportedLayout")
}

func TestCommandOutcome(t *testing.T) {
	t.Parallel()
	healthy, open := fakeRank{status: "healthy"}, fakeRank{status: "unhealthy", fault: "RuntimeError"}
	const id = "action-1"
	failed := fakeRank{status: "unhealthy", ft: "failed", id: id}
	completed := fakeRank{status: "healthy", ft: "completed", id: id}
	earlier := fakeRank{status: "unhealthy", ft: "failed", id: "earlier"}
	recovering := fakeRank{status: "unhealthy", ft: "recovering", id: id}
	dead := fakeRank{status: "dead"}
	for name, tc := range map[string]struct {
		ranks        [3]fakeRank
		kind, reason string
		removed      bool
	}{
		"done":                {[3]fakeRank{healthy, healthy, healthy}, r.Ready, "ServingReduced", true},
		"running":             {[3]fakeRank{healthy, recovering, healthy}, r.Wait, "CommandRunning", false},
		"no evidence":         {[3]fakeRank{open, open, open}, r.Wait, "CommandUnconfirmed", false},
		"unread":              {[3]fakeRank{healthy, {}, healthy}, r.Wait, "CommandUnconfirmed", false},
		"failed on all":       {[3]fakeRank{failed, failed, failed}, r.Commit, "CommandSettled", false},
		"failed in part":      {[3]fakeRank{failed, open, failed}, r.Wait, "CommandUnconfirmed", false},
		"new fault after":     {[3]fakeRank{healthy, open, healthy}, r.Commit, "CommandSettled", true},
		"exit after success":  {[3]fakeRank{healthy, dead, healthy}, r.Commit, "CommandSettled", true},
		"conflicting results": {[3]fakeRank{healthy, failed, healthy}, r.Block, "CommandDiverged", false},
		"all exited":          {[3]fakeRank{dead, dead, dead}, r.Block, "NoSurvivor", false},
		"foreign completion": {
			[3]fakeRank{healthy, {status: "healthy", ft: "completed", id: "other"}, healthy}, r.Block, "ForeignCommand", false,
		},
		"foreign failure": {
			[3]fakeRank{healthy, {status: "unhealthy", ft: "failed", id: "other"}, healthy}, r.Block, "ForeignCommand", false,
		},
		"unrecognized completion": {[3]fakeRank{completed, completed, completed}, r.Wait, "CommandUnconfirmed", false},
		"unrecognized state despite healthy peer": {
			[3]fakeRank{healthy, {status: "unhealthy", ft: "completed", id: id}, healthy}, r.Wait, "CommandUnconfirmed", false,
		},
		"unhealthy with invented completion": {
			[3]fakeRank{open, {status: "unhealthy", ft: "completed", id: id}, open}, r.Wait, "CommandUnconfirmed", false,
		},
		"contradictory": {
			[3]fakeRank{healthy, {status: "healthy", ft: "failed", id: id}, healthy}, r.Wait, "CommandUnconfirmed", false,
		},
		"earlier result remains": {[3]fakeRank{healthy, earlier, healthy}, r.Wait, "CommandUnconfirmed", false},
		"another command": {
			[3]fakeRank{healthy, {status: "unhealthy", ft: "recovering", id: "other"}, healthy}, r.Block, "ForeignCommand", false,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 4)
			rep.lose(3)
			for slot := range 3 {
				rep.fleet.set(slot, open)
			}
			rep.fleet.hold = true
			rep.state.EngineState = `{"version":1,"command":"earlier"}`
			rep.must(r.Command, "RemovingLostRank")
			for slot := range tc.ranks {
				rep.fleet.set(slot, tc.ranks[slot])
			}
			plan := rep.plan(tc.kind, tc.reason)
			if strings.Contains(plan.State, `"removed":[3]`) != tc.removed {
				t.Fatalf("checkpoint %s", plan.State)
			}
			if len(rep.fleet.posts) != 3 {
				t.Fatalf("repeated a command: %+v", rep.fleet.posts)
			}
		})
	}
}

func TestFailedRoundStartsOver(t *testing.T) {
	t.Parallel()
	rep := admitted(t, 4)
	rep.lose(3)
	open := fakeRank{status: "unhealthy", fault: "RuntimeError"}
	for slot := range 3 {
		rep.fleet.set(slot, open)
	}
	rep.fleet.hold = true
	rep.must(r.Command, "RemovingLostRank")
	for slot := range 3 {
		rep.fleet.set(slot, fakeRank{status: "unhealthy", ft: "failed", id: "action-1"})
	}
	rep.must(r.Commit, "CommandSettled")
	if len(rep.state.Admitted) != 4 || rep.state.Excluded != nil || rep.state.EngineState != `{"version":1,"command":"action-1"}` {
		t.Fatalf("a failed round changed membership: %+v", rep.state)
	}
	// vLLM changed nothing, so a new request with a new ID is safe.
	rep.must(r.Command, "RemovingLostRank")
	rep.plan(r.Wait, "CommandRunning")
	for slot := range 3 {
		rep.fleet.set(slot, fakeRank{status: "healthy"})
	}
	rep.fleet.set(1, open)
	// Rank 1 failed again after the shrink. The removal must not run twice.
	rep.must(r.Commit, "CommandSettled")
	if len(rep.state.Admitted) != 4 || !strings.Contains(rep.state.EngineState, `"removed":[3]`) {
		t.Fatalf("%+v", rep.state)
	}
	rep.fleet.hold = false
	rep.must(r.Command, "PausingPeers")
	rep.must(r.Commit, "CommandSettled")
	rep.must(r.Command, "RetryingEngine")
	rep.must(r.Ready, "ServingReduced")
	removals := map[string]int{}
	for _, post := range rep.fleet.posts {
		removals[post.Instruction+" "+post.ID]++
	}
	want := map[string]int{"scale_down action-1": 3, "scale_down action-2": 3, "pause action-3": 2, "retry action-4": 3}
	if !reflect.DeepEqual(removals, want) || len(rep.state.Admitted) != 3 {
		t.Fatalf("%v %+v", removals, rep.state)
	}
}

func TestDispatchSendsOnce(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		change func(*replica)
		calls  int
	}{
		"accepted":         {func(*replica) {}, 3},
		"lost reply":       {func(rep *replica) { rep.fleet.drop[1] = true }, 3},
		"wrong receipt":    {func(rep *replica) { rep.fleet.receipt = "other" }, 3},
		"unissued":         {func(rep *replica) { rep.state.Pending.Issued = false }, 0},
		"no ID":            {func(rep *replica) { rep.state.Pending.ID = "" }, 0},
		"expired":          {func(rep *replica) { rep.state.Pending.Deadline = metav1.NewMicroTime(time.Now()) }, 0},
		"another kind":     {func(rep *replica) { rep.state.Pending.Kind = r.Replace }, 0},
		"edited payload":   {func(rep *replica) { rep.state.Pending.Payload += " " }, 0},
		"another worker":   {func(rep *replica) { rep.state.Pending.Removing = 2 }, 0},
		"returned worker":  {func(rep *replica) { rep.target.Endpoints[3].Terminal = false }, 0},
		"replaced worker":  {func(rep *replica) { rep.target.Endpoints[3].Member.Pod.UID = "new" }, 0},
		"replaced peer":    {func(rep *replica) { rep.target.Endpoints[1].Member.Pod.UID = "new" }, 0},
		"recovered peer":   {func(rep *replica) { rep.fleet.set(1, fakeRank{status: "healthy"}) }, 0},
		"observation only": {func(rep *replica) { rep.target.Recover = false }, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 4)
			rep.lose(3)
			for slot := range 3 {
				rep.fleet.set(slot, fakeRank{status: "unhealthy", fault: "RuntimeError"})
			}
			plan := rep.plan(r.Command, "RemovingLostRank")
			rep.state.Pending = pendingFor(&plan, "action-1")
			tc.change(rep)
			err := rep.driver.Dispatch(t.Context(), rep.input(true))
			if (err == nil) != (name == "accepted") || len(rep.fleet.posts) != tc.calls {
				t.Fatalf("error %v, requests %+v", err, rep.fleet.posts)
			}
		})
	}
}

func TestVerifyNeedsExactMembers(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*replica, []api.Member) []api.Member{
		"valid": func(_ *replica, m []api.Member) []api.Member { return m },
		"none":  func(*replica, []api.Member) []api.Member { return nil },
		"short completion": func(rep *replica, m []api.Member) []api.Member {
			rep.fleet.completed = strings.Replace(completion, "8", "3", 1)
			return m
		},
		"another port": func(_ *replica, m []api.Member) []api.Member {
			m[1].Port = 8001
			return m
		},
		"replaced Pod": func(rep *replica, m []api.Member) []api.Member {
			rep.target.Endpoints[1].Member.Pod.UID = "new"
			return m
		},
		"terminal Pod": func(rep *replica, m []api.Member) []api.Member {
			rep.target.Endpoints[1].Terminal = true
			return m
		},
		"unknown slot": func(_ *replica, m []api.Member) []api.Member {
			m[1].Slot = 9
			return m
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 2)
			members := change(rep, slices.Clone(rep.state.Admitted))
			if err := rep.driver.Verify(t.Context(), rep.input(true), members); (err == nil) != (name == "valid") {
				t.Fatal(err)
			}
		})
	}
}

func TestRuntimePrerequisites(t *testing.T) {
	t.Parallel()
	for reason, change := range map[string]func(*vllm.Options){
		"EngineCredentialMissing": func(opts *vllm.Options) { opts.APIKeyFile = "" },
		"UnsupportedRanksPerPod":  func(opts *vllm.Options) { opts.RanksPerPod = 2 },
	} {
		rep := newReplica(t, 2)
		opts := options(t)
		change(opts)
		rep.driver = runtimeFor(t, opts, true, rep.fleet.serve)
		rep.plan(r.Block, reason)
	}
	rep := newReplica(t, 2)
	rep.driver = runtimeFor(t, options(t), false, rep.fleet.serve)
	rep.plan(r.Block, "ObserveOnly")
	if _, err := vllm.NewRuntime(options(t), true, nil); err == nil {
		t.Error("accepted recovery without a send guard")
	}
	if _, err := vllm.NewRuntime(options(t), false, nil); err != nil {
		t.Errorf("refused observation: %v", err)
	}
	if _, err := vllm.NewRuntime(nil, false, nil); err == nil {
		t.Error("accepted missing options")
	}
}
