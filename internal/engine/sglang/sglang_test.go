// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package sglang_test

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/sglang"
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

const perNode = 4

// cohort imitates one SGLang v1.0.1 deployment. Every rank answers a status
// request, so a lost rank blocks that request and all later ones.
type cohort struct {
	mu       sync.Mutex
	args     map[string]any
	resize   map[string]any
	entries  []map[string]any
	info     int
	mirror   int
	ready    int
	health   map[int]int
	inactive map[int]bool
	wedged   bool
	reads    int
	reply    string
	writes   []string
	pinned   []int
	keys     map[string]string
	tls      bool
}

func elastic(width int) map[string]any {
	return map[string]any{
		"is_scaling_elastic_ep": false, "effective_ep_size": width, "pending_ep_size": nil, "scale_phase": "idle",
		"elastic_ep_last_error": nil,
	}
}

func newCohort(nodes int) *cohort {
	width := nodes * perNode
	c := &cohort{
		args: map[string]any{
			"served_model_name": "model", "nnodes": nodes, "node_rank": 0, "tp_size": width, "attn_dp_size": width,
			"dp_size": 1, "elastic_ep_backend": "mooncake", "moe_a2a_backend": "mooncake", "max_ep_size": nil,
		},
		resize: map[string]any{
			"is_scaling_elastic_ep": false, "effective_ep_size": width, "pending_ep_size": nil, "scale_phase": "idle",
			"last_error": nil, "operation_id": nil, "retired_ranks": []int{}, "safe_to_terminate_ranks": []int{},
		}, info: 200, mirror: 200, ready: 200,
		health: map[int]int{}, inactive: map[int]bool{}, keys: map[string]string{},
	}
	for range width {
		c.entries = append(c.entries, elastic(width))
	}
	return c
}

//nolint:gocritic // The status code and body need no names.
func (c *cohort) serve(req *http.Request) (int, string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	node, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "192.0.2."))
	if err != nil || req.URL.Port() != "30000" || (req.URL.Scheme == "https") != (c.tls && node == 0) {
		return 0, ""
	}
	c.keys[req.URL.Path] = req.Header.Get("Authorization")
	if node > 0 {
		if code, found := c.health[node]; found || req.Method+req.URL.Path != "GET/health" {
			return code, ""
		}
		return 200, ""
	}
	switch req.Method + " " + req.URL.Path {
	case "GET /ready":
		return c.ready, ""
	case "GET /is_scaling_elastic_ep":
		return c.mirror, encode(c.resize)
	case "GET /server_info":
		c.reads++
		if c.wedged = c.wedged || slices.Contains(slices.Collect(maps.Values(c.inactive)), true); c.wedged {
			return 0, ""
		}
		c.args["internal_states"] = c.entries
		return c.info, encode(c.args)
	case "POST /generate":
		return c.generate(req.Body)
	}
	c.writes = append(c.writes, req.Method+" "+req.URL.Path)
	return 404, ""
}

func encode(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(data)
}

//nolint:gocritic // The status code and body need no names.
func (c *cohort) generate(body io.Reader) (int, string) {
	var request struct {
		Rank *int `json:"routed_dp_rank"`
	}
	if json.NewDecoder(body).Decode(&request) != nil || request.Rank == nil {
		return 400, ""
	}
	c.pinned = append(c.pinned, *request.Rank)
	if c.inactive[*request.Rank] {
		return 200, fmt.Sprintf(`{"text":"","meta_info":{"finish_reason":{"type":"abort","message":"DP rank %d is not active."}}}`,
			*request.Rank)
	}
	if c.reply != "" {
		return 200, c.reply
	}
	return 200, fmt.Sprintf(`{"text":"","meta_info":{"dp_rank":%d,"completion_tokens":8,`+
		`"finish_reason":{"type":"length","length":8}}}`, *request.Rank)
}

// mask makes SGLang drop or readmit the ranks of one node.
func (c *cohort) mask(node int, inactive bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for rank := node * perNode; rank < (node+1)*perNode; rank++ {
		c.inactive[rank] = inactive
	}
}

func options(t *testing.T) *sglang.Options {
	t.Helper()
	secret := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(secret, []byte("test-only\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &sglang.Options{APIPort: 30000, Timeout: time.Second, APIKeyFile: secret}
}

func runtimeFor(t *testing.T, enabled bool, server roundTrip) *sglang.Runtime {
	t.Helper()
	driver, err := sglang.NewRuntime(options(t), enabled, func(http.RoundTripper) http.RoundTripper { return server })
	if err != nil {
		t.Fatal(err)
	}
	return driver
}

func endpoints(size int) []r.Endpoint {
	eps := make([]r.Endpoint, 0, size)
	for i := range size {
		name := fmt.Sprintf("pod-%d", i)
		eps = append(eps, r.Endpoint{
			IP: fmt.Sprintf("192.0.2.%d", i), PortsSet: true,
			Member: api.Member{
				Slot: int32(i), Pod: api.Ref{Name: name, UID: types.UID(name)}, //nolint:gosec // Test sizes are small.
				Address: fmt.Sprintf("192.0.2.%d", i), ContainerID: "container-" + name,
			},
		})
	}
	return eps
}

type replica struct {
	t      *testing.T
	cohort *cohort
	driver r.Plugin
	target *r.Target
	state  *api.ReplicaStatus
}

func newReplica(t *testing.T, nodes int) *replica {
	t.Helper()
	c := newCohort(nodes)
	return &replica{
		t: t, cohort: c, driver: runtimeFor(t, true, c.serve), state: &api.ReplicaStatus{},
		target: &r.Target{Engine: "sglang", Model: "model", Recover: true, Endpoints: endpoints(nodes)},
	}
}

func admitted(t *testing.T, nodes int) *replica {
	t.Helper()
	rep := newReplica(t, nodes)
	rep.accept("ServingFull")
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

// accept verifies and records a membership the way the shared controller does.
func (rep *replica) accept(reason string) {
	rep.t.Helper()
	plan := rep.plan(r.Ready, reason)
	if err := rep.driver.Verify(rep.t.Context(), rep.input(true), plan.Admitted); err != nil {
		rep.t.Fatal(err)
	}
	rep.state.Admitted, rep.state.Excluded, rep.state.EngineState = plan.Admitted, plan.Excluded, plan.State
}

func (rep *replica) restart(slot int) {
	member := &rep.target.Endpoints[slot].Member
	member.RestartCount++
	member.ContainerID = fmt.Sprintf("container-%d-%d", slot, member.RestartCount)
	rep.target.Endpoints[slot].Terminal = false
}

func (rep *replica) health(slot, code int) {
	rep.cohort.mu.Lock()
	defer rep.cohort.mu.Unlock()
	rep.cohort.health[slot] = code
}

func TestNativeRejoin(t *testing.T) {
	t.Parallel()
	// Two nodes lose half of the ranks, and more nodes lose a minority.
	for _, nodes := range []int{2, 3, 4} {
		t.Run(strconv.Itoa(nodes), func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, nodes)
			before := *rep.state.DeepCopy()
			rep.target.Endpoints[1].Terminal = true
			rep.health(1, 0)
			rep.cohort.mask(1, true)
			rep.plan(r.Wait, "AwaitingWorkerRestart")
			rep.restart(1)
			rep.plan(r.Wait, "AwaitingWorker")
			rep.cohort.mask(1, false)
			rep.health(1, 200)
			if plan := rep.driver.Plan(rep.input(false)); plan.Kind != r.Wait || plan.Reason != "ConfirmingRestart" {
				t.Fatalf("acted on one observation: %+v", plan)
			}
			rep.cohort.pinned = nil
			rep.accept("NativeRejoin")
			want := before.Admitted
			want[1].RestartCount, want[1].ContainerID = 1, "container-1-1"
			slices.Sort(rep.cohort.pinned)
			width := nodes * perNode
			state := fmt.Sprintf(`{"version":1,"width":%d,"dp_ranks":%d,"restarts":1}`, width, width)
			if !slices.Equal(rep.state.Admitted, want) || rep.state.Excluded != nil || rep.state.EngineState != state ||
				len(rep.cohort.pinned) != width || len(slices.Compact(rep.cohort.pinned)) != width {
				t.Fatalf("%+v pinned %v", rep.state, rep.cohort.pinned)
			}
			rep.accept("ServingFull")
			// The rejoin needs a fresh scheduler report after confirmation.
			if rep.cohort.reads != 3 || rep.cohort.wedged || len(rep.cohort.writes) != 0 {
				t.Fatalf("reads %d, blocked %t, sent %v", rep.cohort.reads, rep.cohort.wedged, rep.cohort.writes)
			}
		})
	}
}

func TestRejoinNeedsEveryProof(t *testing.T) {
	t.Parallel()
	entry := func(name string, value any) func(*replica) {
		return func(rep *replica) { rep.cohort.entries[5][name] = value }
	}
	member := func(change func(*api.Member)) func(*replica) {
		return func(rep *replica) { change(&rep.target.Endpoints[1].Member) }
	}
	for name, tc := range map[string]struct {
		kind, reason string
		setup        func(*replica)
	}{
		"complete": {r.Ready, "NativeRejoin", func(*replica) {}},
		"missing entry": {r.Wait, "ObservationIncomplete", func(rep *replica) {
			rep.cohort.entries = rep.cohort.entries[1:]
		}},
		"no entries": {r.Wait, "ObservationIncomplete", func(rep *replica) {
			rep.cohort.entries = []map[string]any{}
		}},
		"inactive rank":        {r.Wait, "RanksInactive", entry("is_scaling_elastic_ep", true)},
		"resized rank":         {r.Block, "NativeResizeUnsupported", entry("effective_ep_size", 8)},
		"resizing rank":        {r.Block, "NativeResizeUnsupported", entry("pending_ep_size", 8)},
		"failed phase":         {r.Block, "NativeResizeUnsupported", entry("scale_phase", "failed")},
		"rank error":           {r.Block, "NativeFailure", entry("elastic_ep_last_error", "timeout")},
		"null entry field":     {r.Wait, "LeaderUnreadable", entry("is_scaling_elastic_ep", nil)},
		"status never answers": {r.Wait, "LeaderUnreadable", func(rep *replica) { rep.cohort.wedged = true }},
		"leader not ready":     {r.Wait, "LeaderNotReady", func(rep *replica) { rep.cohort.ready = 503 }},
		"worker silent":        {r.Wait, "AwaitingWorker", func(rep *replica) { rep.health(1, 0) }},
		"other worker silent":  {r.Wait, "AwaitingWorker", func(rep *replica) { rep.health(2, 0) }},
		"resize in progress": {r.Block, "NativeResizeUnsupported", func(rep *replica) {
			rep.cohort.resize["is_scaling_elastic_ep"] = true
		}},
		"new Pod":            {r.Block, "MemberIdentityChanged", member(func(m *api.Member) { m.Pod.UID = "new" })},
		"other Pod name":     {r.Block, "MemberIdentityChanged", member(func(m *api.Member) { m.Pod.Name = "new" })},
		"other address":      {r.Block, "MemberIdentityChanged", member(func(m *api.Member) { m.Address = "192.0.2.9" })},
		"same restart count": {r.Block, "MemberIdentityChanged", member(func(m *api.Member) { m.RestartCount = 0 })},
		"same container": {r.Block, "MemberIdentityChanged", member(func(m *api.Member) {
			m.ContainerID = "container-pod-1"
		})},
		"unnamed container": {r.Block, "MemberIdentityChanged", member(func(m *api.Member) { m.ContainerID = "" })},
		"leader restarted":  {r.Block, "LeaderIdentityChanged", func(rep *replica) { rep.restart(0) }},
		"two restarts":      {r.Block, "AdditionalLoss", func(rep *replica) { rep.restart(2) }},
		"changed layout": {r.Block, "InvalidCheckpoint", func(rep *replica) {
			rep.state.EngineState = `{"version":1,"width":8,"dp_ranks":8}`
		}},
		"publish pending": {r.Wait, "ActionPending", func(rep *replica) { rep.state.Pending = &api.Action{Kind: r.Publish} }},
		"growth claimed":  {r.Wait, "ActionPending", func(rep *replica) { rep.state.GrowthClaim = api.GrowthPending }},
		"open port":       {r.Block, "WorkerPortOpen", func(rep *replica) { rep.target.Endpoints[1].Ports = "30000" }},
		"absent port":     {r.Block, "WorkerPortOpen", func(rep *replica) { rep.target.Endpoints[1].PortsSet = false }},
		"worker had port": {r.Block, "InvalidCheckpoint", func(rep *replica) { rep.state.Admitted[1].Port = 30000 }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 3)
			rep.restart(1)
			tc.setup(rep)
			rep.plan(tc.kind, tc.reason)
		})
	}
}

func TestStatusIsReadSparingly(t *testing.T) {
	t.Parallel()
	rep := newReplica(t, 3)
	rep.cohort.wedged = true
	for range 3 {
		rep.plan(r.Wait, "LeaderUnreadable")
	}
	if rep.cohort.reads != 1 {
		t.Errorf("repeated an unanswered request %d times", rep.cohort.reads)
	}
	rep = newReplica(t, 3)
	rep.cohort.entries[0]["is_scaling_elastic_ep"] = true
	rep.plan(r.Wait, "RanksInactive")
	rep.cohort.entries[0]["is_scaling_elastic_ep"] = false
	rep.accept("ServingFull")
	for _, state := range []func(){
		func() { rep.health(1, 0) },
		func() { rep.target.Endpoints[1].Terminal = true },
		func() { rep.target.Endpoints[1].Absent = true },
	} {
		reads := rep.cohort.reads
		state()
		rep.target.Endpoints[2].Member.ContainerID += "-new"
		rep.input(true)
		if rep.cohort.reads != reads {
			t.Error("read the status of a cohort with a lost worker")
		}
	}
}

func TestPlanHolds(t *testing.T) {
	t.Parallel()
	arg := func(name string, value any) func(*replica) {
		return func(rep *replica) { rep.cohort.args[name] = value }
	}
	resize := func(name string, value any) func(*replica) {
		return func(rep *replica) { rep.cohort.resize[name] = value }
	}
	for name, tc := range map[string]struct {
		kind, reason string
		setup        func(*replica)
	}{
		"other backend":    {r.Block, "NativeRecoveryUnsupported", arg("elastic_ep_backend", "nixl")},
		"other exchange":   {r.Block, "NativeRecoveryUnsupported", arg("moe_a2a_backend", "nixl")},
		"no backend":       {r.Block, "NativeRecoveryUnsupported", arg("elastic_ep_backend", nil)},
		"resizable":        {r.Block, "NativeResizeUnsupported", arg("max_ep_size", 16)},
		"other model":      {r.Block, "ModelMismatch", arg("served_model_name", "other")},
		"node count":       {r.Block, "UnsupportedLayout", arg("nnodes", 2)},
		"uneven ranks":     {r.Block, "UnsupportedLayout", arg("attn_dp_size", 5)},
		"not first node":   {r.Block, "UnsupportedLayout", arg("node_rank", 1)},
		"changed width":    {r.Block, "NativeResizeUnsupported", arg("tp_size", 24)},
		"resized":          {r.Block, "NativeResizeUnsupported", resize("scale_phase", "serving_shrunk")},
		"resizing":         {r.Block, "NativeResizeUnsupported", resize("pending_ep_size", 8)},
		"no resize state":  {r.Wait, "LeaderUnreadable", func(rep *replica) { delete(rep.cohort.resize, "pending_ep_size") }},
		"admin key needed": {r.Wait, "LeaderUnreadable", func(rep *replica) { rep.cohort.mirror = 401 }},
		"key refused":      {r.Wait, "LeaderUnreadable", func(rep *replica) { rep.cohort.info = 401 }},
		"not ready":        {r.Wait, "LeaderNotReady", func(rep *replica) { rep.cohort.ready = 503 }},
		"leader exited":    {r.Block, "LeaderLost", func(rep *replica) { rep.target.Endpoints[0].Terminal = true }},
		"worker silent":    {r.Wait, "AwaitingWorker", func(rep *replica) { rep.health(1, 0) }},
		"worker missing":   {r.Wait, "AwaitingWorker", func(rep *replica) { rep.target.Endpoints[1].Absent = true }},
		"bad checkpoint":   {r.Block, "InvalidEngineState", func(rep *replica) { rep.state.EngineState = `{"version":2}` }},
		"lost member":      {r.Block, "InvalidCheckpoint", func(rep *replica) { rep.state.Admitted = rep.state.Admitted[:2] }},
		"excluded member":  {r.Block, "InvalidCheckpoint", func(rep *replica) { rep.state.Excluded = &rep.state.Admitted[1] }},
		"command":          {r.Block, "InvalidCheckpoint", func(rep *replica) { rep.state.Pending = &api.Action{Kind: r.Command} }},
		"publish":          {r.Ready, "ServingFull", func(rep *replica) { rep.state.Pending = &api.Action{Kind: r.Publish} }},
		"another engine":   {r.Block, "EngineMismatch", func(rep *replica) { rep.target.Engine = "vllm" }},
		"observe only":     {r.Block, "ObserveOnly", func(rep *replica) { rep.target.Recover = false }},
		"no model":         {r.Block, "ModelMissing", func(rep *replica) { rep.target.Model = "" }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 3)
			tc.setup(rep)
			// A new manager has no earlier reading.
			rep.driver = runtimeFor(t, true, rep.cohort.serve)
			rep.plan(tc.kind, tc.reason)
		})
	}
}

func TestIncompleteStatusHolds(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"served_model_name", "nnodes", "node_rank", "tp_size", "attn_dp_size", "dp_size", "elastic_ep_backend", "max_ep_size",
		"moe_a2a_backend", "is_scaling_elastic_ep", "effective_ep_size", "pending_ep_size", "scale_phase",
		"elastic_ep_last_error",
	} {
		rep := newReplica(t, 2)
		delete(rep.cohort.args, name)
		delete(rep.cohort.entries[3], name)
		if plan := rep.driver.Plan(rep.input(true)); plan.Kind != r.Wait || plan.Reason != "LeaderUnreadable" {
			t.Errorf("without %s: %+v", name, plan)
		}
	}
}

func TestWorkerHealthStaysPlain(t *testing.T) {
	t.Parallel()
	rep := newReplica(t, 2)
	rep.cohort.tls = true
	opts := options(t)
	opts.HTTPS = true
	driver, err := sglang.NewRuntime(opts, true, func(http.RoundTripper) http.RoundTripper { return roundTrip(rep.cohort.serve) })
	if err != nil {
		t.Fatal(err)
	}
	rep.driver = driver
	rep.accept("ServingFull")
	if rep.cohort.keys["/health"] != "" {
		t.Error("sent the API key in plain text")
	}
}

func TestInitialMembership(t *testing.T) {
	t.Parallel()
	rep := newReplica(t, 2)
	rep.health(1, 0)
	rep.plan(r.Wait, "AwaitingWorker")
	rep.health(1, 200)
	rep.plan(r.Ready, "ServingFull")
	rep.state.EngineState = `{"version":1,"width":8,"dp_ranks":8}`
	rep.plan(r.Block, "InvalidCheckpoint")
}

func TestVerifyPinsEveryRank(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*replica, []api.Member) []api.Member{
		"valid":          func(_ *replica, m []api.Member) []api.Member { return m },
		"none":           func(*replica, []api.Member) []api.Member { return nil },
		"without leader": func(_ *replica, m []api.Member) []api.Member { return m[1:] },
		"part of it":     func(_ *replica, m []api.Member) []api.Member { return m[:2] },
		"out of order":   func(_ *replica, m []api.Member) []api.Member { return []api.Member{m[0], m[2], m[1]} },
		// SGLang answers a refused pin with status 200 and an abort.
		"inactive rank": func(rep *replica, m []api.Member) []api.Member {
			rep.cohort.inactive[5] = true
			return m
		},
		"another rank answered": func(rep *replica, m []api.Member) []api.Member {
			rep.cohort.reply = `{"meta_info":{"dp_rank":0,"completion_tokens":8,"finish_reason":{"type":"length"}}}`
			return m
		},
		"no rank reported": func(rep *replica, m []api.Member) []api.Member {
			rep.cohort.reply = `{"meta_info":{"completion_tokens":8,"finish_reason":{"type":"length"}}}`
			return m
		},
		"serving port on worker": func(_ *replica, m []api.Member) []api.Member {
			m[1].Port = 30000
			return m
		},
		"replaced worker": func(rep *replica, m []api.Member) []api.Member {
			rep.target.Endpoints[1].Member.ContainerID = "new"
			return m
		},
		"unreadable leader": func(rep *replica, m []api.Member) []api.Member {
			rep.cohort.mirror = 0
			return m
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 3)
			members := change(rep, slices.Clone(rep.state.Admitted))
			if err := rep.driver.Verify(t.Context(), rep.input(true), members); (err == nil) != (name == "valid") {
				t.Fatal(err)
			}
		})
	}
}

func TestDispatchNeverSends(t *testing.T) {
	t.Parallel()
	rep := admitted(t, 2)
	rep.state.Pending = &api.Action{
		ID: "action", Kind: r.Command, Issued: true, Payload: `{"new_ep_size":4}`, Removing: 1,
		Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
	}
	if err := rep.driver.Dispatch(t.Context(), rep.input(true)); err == nil || len(rep.cohort.writes) != 0 {
		t.Fatalf("error %v, sent %v", err, rep.cohort.writes)
	}
}

func TestCredentialStaysWithRecoverableLeader(t *testing.T) {
	t.Parallel()
	for _, recoverable := range []bool{true, false} {
		rep := newReplica(t, 2)
		rep.target.Recover = recoverable
		rep.input(false)
		want := ""
		if recoverable {
			want = "Bearer test-only"
		}
		if rep.cohort.keys["/server_info"] != want || rep.cohort.keys["/ready"] != "" || rep.cohort.keys["/health"] != "" {
			t.Errorf("recover=%t sent %v", recoverable, rep.cohort.keys)
		}
	}
}

func TestOptions(t *testing.T) {
	t.Parallel()
	var opts sglang.Options
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	opts.BindFlags(flags)
	if err := flags.Parse(nil); err != nil || opts.APIPort != 30000 || opts.Timeout != 5*time.Second {
		t.Fatalf("%+v %v", opts, err)
	}
	flags.VisitAll(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, "sglang-") {
			t.Errorf("flag %s", f.Name)
		}
	})
	if _, err := sglang.NewRuntime(&opts, false, nil); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*sglang.Options){
		"port":             func(o *sglang.Options) { o.APIPort = 0 },
		"timeout":          func(o *sglang.Options) { o.Timeout = 0 },
		"missing key file": func(o *sglang.Options) { o.APIKeyFile = "/nonexistent" },
		"CA without HTTPS": func(o *sglang.Options) { o.CAFile = "/nonexistent" },
		"missing CA": func(o *sglang.Options) {
			o.HTTPS = true
			o.CAFile = "/nonexistent"
		},
	} {
		invalid := opts
		change(&invalid)
		if _, err := sglang.NewRuntime(&invalid, false, nil); err == nil {
			t.Errorf("accepted invalid %s", name)
		}
	}
	if _, err := sglang.NewRuntime(&opts, true, nil); err == nil {
		t.Error("accepted recovery without a send guard")
	}
	rep := newReplica(t, 2)
	rep.driver = runtimeFor(t, false, rep.cohort.serve)
	rep.plan(r.Block, "ObserveOnly")
}

func TestResizeEvidence(t *testing.T) {
	t.Parallel()
	for name, value := range map[string]any{
		"last_error": "timeout", "operation_id": "unexpected", "retired_ranks": []int{1}, "safe_to_terminate_ranks": []int{1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep := admitted(t, 3)
			rep.restart(1)
			rep.cohort.resize[name] = value
			rep.plan(r.Block, "NativeResizeUnsupported")
			delete(rep.cohort.resize, name)
			rep.plan(r.Wait, "LeaderUnreadable")
		})
	}
}
