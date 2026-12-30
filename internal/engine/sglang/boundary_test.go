// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package sglang_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// ranks is a minimal vLLM deployment with one rank per Pod.
type ranks struct {
	mu     sync.Mutex
	status []string
	writes []string
	voted  int
}

//nolint:gocritic // The status code and body need no names.
func (v *ranks) serve(req *http.Request) (int, string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	index, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "192.0.2."))
	if err != nil || req.URL.Port() != "8000" {
		return 0, ""
	}
	switch req.URL.Path {
	case "/health":
		return 200, ""
	case "/v1/fault_tolerance/status":
		return 200, fmt.Sprintf(`{"schema_version":1,"total_engines":1,"engines":[{"id":%d,"status":%q}]}`, index, v.status[index])
	case "/v1/completions":
		return 200, `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`
	}
	var request struct {
		Instruction string `json:"instruction"`
		ID          string `json:"request_id"`
	}
	if json.NewDecoder(req.Body).Decode(&request) != nil {
		return 400, ""
	}
	v.writes = append(v.writes, request.Instruction)
	if request.Instruction == "pause" {
		v.status[index] = "unhealthy"
	} else if v.voted++; v.voted == len(v.status)-1 {
		for i := range v.voted {
			v.status[i] = "healthy"
		}
	}
	return 202, fmt.Sprintf(`{"request_id":%q}`, request.ID)
}

// pass is one engine-neutral reconcile step. It never inspects engine state.
func pass(t *testing.T, plugin r.Plugin, target *r.Target, st *api.ReplicaStatus) string {
	t.Helper()
	read := func() r.Input {
		return r.Input{Target: target, State: st.DeepCopy(), Snapshot: plugin.Observe(t.Context(), target), Confirmed: true}
	}
	in := read()
	plan := plugin.Plan(in)
	if again := plugin.Plan(in); !reflect.DeepEqual(plan, again) {
		t.Fatalf("plan is not pure: %+v %+v", plan, again)
	}
	if plan.State != "" && !json.Valid([]byte(plan.State)) || len(plan.State) > 8192 {
		t.Fatalf("checkpoint %q", plan.State)
	}
	switch plan.Kind {
	case r.Ready:
		if err := plugin.Verify(t.Context(), in, plan.Admitted); err != nil {
			t.Fatal(err)
		}
		st.Admitted, st.Excluded, st.EngineState, st.Pending = plan.Admitted, plan.Excluded, plan.State, nil
	case r.Commit:
		st.EngineState, st.Pending = plan.State, nil
	case r.Command:
		now := time.Now()
		st.Pending = &api.Action{
			ID: "id", Kind: r.Command, Issued: true, Payload: plan.Payload, Removing: plan.Removing,
			StartedAt: metav1.NewMicroTime(now), Deadline: metav1.NewMicroTime(now.Add(time.Minute)),
		}
		executor, ok := plugin.(r.ActionExecutor)
		if !ok {
			t.Fatal("command proposed without an executor")
		}
		if err := executor.Dispatch(t.Context(), read()); err != nil {
			t.Fatal(err)
		}
	}
	return plan.Kind
}

func TestEnginesShareOneBoundary(t *testing.T) {
	t.Parallel()
	const size = 3
	group := newCohort(size)
	fleet := &ranks{status: []string{"healthy", "healthy", "healthy"}}
	first, err := vllm.NewRuntime(&vllm.Options{
		APIPort: 8000, StorePort: 29600, RanksPerPod: 1, Timeout: time.Second, PauseTimeout: time.Second,
		APIKeyFile: options(t).APIKeyFile,
	}, true, func(http.RoundTripper) http.RoundTripper { return roundTrip(fleet.serve) })
	if err != nil {
		t.Fatal(err)
	}
	plugins := map[string]r.Plugin{"vllm": first, "sglang": runtimeFor(t, true, group.serve)}
	// The same loop ends in different native outcomes. vLLM removes the lost
	// rank with two commands. SGLang takes the restarted worker back by itself.
	steps := map[string][]string{
		"vllm":   {r.Command, r.Commit, r.Command, r.Ready, r.Ready},
		"sglang": {r.Wait, r.Ready, r.Ready},
	}
	checkpoints := map[string]string{}
	for name, plugin := range plugins {
		target := &r.Target{Engine: name, Model: "model", Recover: true, Endpoints: endpoints(size)}
		st := &api.ReplicaStatus{}
		if kind := pass(t, plugin, target, st); kind != r.Ready || len(st.Admitted) != size {
			t.Fatalf("%s: %s %+v", name, kind, st)
		}
		lost := st.Admitted[2]
		target.Endpoints[2].Terminal = true
		kinds := make([]string, 0, len(steps[name]))
		kinds = append(kinds, pass(t, plugin, target, st))
		restarted := &target.Endpoints[2]
		restarted.Terminal, restarted.Member.RestartCount, restarted.Member.ContainerID = name == "vllm", 1, "restarted"
		if name == "vllm" {
			restarted.Member = lost
			restarted.Member.Port = 0
		}
		for range steps[name][1:] {
			kinds = append(kinds, pass(t, plugin, target, st))
		}
		if !slices.Equal(kinds, steps[name]) {
			t.Fatalf("%s: %v", name, kinds)
		}
		if name == "vllm" && (len(st.Admitted) != 2 || st.Excluded == nil || *st.Excluded != lost) ||
			name == "sglang" && (len(st.Admitted) != 3 || st.Excluded != nil || st.Admitted[2].ContainerID != "restarted") {
			t.Fatalf("%s: %+v", name, st)
		}
		checkpoints[name] = st.EngineState
	}
	if len(group.writes) != 0 || !slices.Equal(fleet.writes, []string{"pause", "pause", "scale_down", "scale_down"}) {
		t.Fatalf("vllm %v, sglang %v", fleet.writes, group.writes)
	}

	// A checkpoint or target of one engine never drives the other.
	other := map[string]string{"vllm": "sglang", "sglang": "vllm"}
	fleet.status = []string{"healthy", "healthy", "healthy"}
	for name, plugin := range plugins {
		target := &r.Target{Engine: name, Model: "model", Recover: true, Endpoints: endpoints(size)}
		st := &api.ReplicaStatus{}
		pass(t, plugin, target, st)
		st.EngineState = checkpoints[other[name]]
		if kind := pass(t, plugin, target, st); kind != r.Block {
			t.Errorf("%s used the checkpoint of %s: %s", name, other[name], kind)
		}
		target.Engine = other[name]
		if kind := pass(t, plugin, target, st); kind != r.Block {
			t.Errorf("%s accepted a %s target: %s", name, other[name], kind)
		}
	}
}
