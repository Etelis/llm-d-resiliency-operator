// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package sglang

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// report combines GET /server_info, which describes the parallel layout and
// every data parallel rank, with the resize state of the API server.
type report struct {
	Model    string      `json:"served_model_name"`
	Nodes    int         `json:"nnodes"`
	NodeRank int         `json:"node_rank"`
	Width    int         `json:"tp_size"`
	DPRanks  int         `json:"attn_dp_size"`
	DPSize   int         `json:"dp_size"`
	Backend  *string     `json:"elastic_ep_backend"`
	Exchange string      `json:"moe_a2a_backend"`
	MaxWidth *int        `json:"max_ep_size"`
	States   []epState   `json:"internal_states"`
	Resize   resizeState `json:"-"`
}

type scaleState struct {
	Changing bool   `json:"is_scaling_elastic_ep"`
	Width    int    `json:"effective_ep_size"`
	Pending  *int   `json:"pending_ep_size"`
	Phase    string `json:"scale_phase"`
}

type epState struct {
	scaleState
	Error *string `json:"elastic_ep_last_error"`
}

// The API server mirrors resize operations. These fields are distinct from
// the per-rank errors in the scheduler replies returned by /server_info.
type resizeState struct {
	scaleState
	Error     *string `json:"last_error"`
	Operation *string `json:"operation_id"`
	Retired   []int   `json:"retired_ranks"`
	Safe      []int   `json:"safe_to_terminate_ranks"`
}

// parse rejects a reply that omits a field or sets a required one to null,
// because the zero value of several fields would mean a healthy cohort.
func parse(data []byte) *report {
	var fields struct {
		States []map[string]json.RawMessage `json:"internal_states"`
	}
	var top map[string]json.RawMessage
	current := &report{}
	if json.Unmarshal(data, current) != nil || json.Unmarshal(data, &top) != nil || json.Unmarshal(data, &fields) != nil {
		return nil
	}
	if !present(top, []string{
		"served_model_name", "nnodes", "node_rank", "tp_size", "attn_dp_size", "dp_size", "moe_a2a_backend", "internal_states",
	}, []string{"elastic_ep_backend", "max_ep_size"}) {
		return nil
	}
	// SGLang omits the elastic fields when the feature is off.
	if current.Backend == nil {
		return current
	}
	for _, state := range fields.States {
		if _, found := state["elastic_ep_last_error"]; !found || !completeState(state) {
			return nil
		}
	}
	return current
}

func completeState(fields map[string]json.RawMessage) bool {
	return present(fields, []string{"is_scaling_elastic_ep", "effective_ep_size", "scale_phase"}, []string{"pending_ep_size"})
}

func present(fields map[string]json.RawMessage, required, nullable []string) bool {
	for _, name := range required {
		if value, found := fields[name]; !found || string(value) == "null" {
			return false
		}
	}
	for _, name := range nullable {
		if _, found := fields[name]; !found {
			return false
		}
	}
	return true
}

func (driver *Runtime) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	size := len(target.Endpoints)
	snap := &r.Snapshot{Expected: size, Samples: make([]r.Sample, size)}
	var wg sync.WaitGroup
	for index := range target.Endpoints {
		ep := &target.Endpoints[index]
		sample := &snap.Samples[index]
		*sample = r.Sample{Member: ep.Member, State: r.Unknown}
		switch {
		case ep.Terminal:
			sample.State = r.Terminal
		case ep.Absent || ep.IP == "":
			sample.State = r.Missing
		case index == 0:
			wg.Go(func() { sample.State = driver.probe(ctx, driver.leaderURL(ep.IP, "/ready")) })
		default:
			wg.Go(func() { sample.State = driver.probe(ctx, driver.workerURL(ep.IP)) })
		}
	}
	wg.Wait()
	var current *report
	if serving(snap) {
		current = driver.inspect(ctx, target, false)
	}
	snap.Engine = current
	return snap
}

func serving(snap *r.Snapshot) bool {
	for i := range snap.Samples {
		if snap.Samples[i].State != r.Serving {
			return false
		}
	}
	return len(snap.Samples) > 0
}

// inspect caches layout by container identity between membership changes. SGLang waits
// for every rank to answer that request, without a timeout. A lost rank would
// block the request and every later one, so inspect never repeats it needlessly.
func (driver *Runtime) inspect(ctx context.Context, target *r.Target, fresh bool) *report {
	ip := target.Endpoints[0].IP
	resize := driver.resizing(ctx, target)
	if resize == nil {
		return nil
	}
	known := driver.recall(target)
	if fresh {
		known.current = nil
	}
	if known.current == nil {
		if time.Now().Before(known.retry) {
			return nil
		}
		data, code, err := driver.call(ctx, http.MethodGet, driver.leaderURL(ip, "/server_info"), target.Recover, nil)
		if err == nil && code == http.StatusOK {
			known.current = parse(data)
		}
		complete := known.current != nil && healthy(known.current).Kind == ""
		if known.current == nil {
			known.retry = time.Now().Add(rereadDelay)
		}
		if known.current == nil || complete {
			driver.remember(target, known)
		}
	}
	if known.current == nil {
		return nil
	}
	current := *known.current
	current.Resize = *resize
	return &current
}

// resizing reads the state that the API server keeps itself, so this request
// does not depend on any rank.
func (driver *Runtime) resizing(ctx context.Context, target *r.Target) *resizeState {
	url := driver.leaderURL(target.Endpoints[0].IP, "/is_scaling_elastic_ep")
	data, code, err := driver.call(ctx, http.MethodGet, url, target.Recover, nil)
	var fields map[string]json.RawMessage
	state := &resizeState{}
	if err != nil || code != http.StatusOK || json.Unmarshal(data, &fields) != nil || !completeState(fields) ||
		!present(fields, []string{"retired_ranks", "safe_to_terminate_ranks"}, []string{"operation_id", "last_error"}) ||
		json.Unmarshal(data, state) != nil {
		return nil
	}
	return state
}

type reading struct {
	members []api.Member
	current *report
	retry   time.Time
}

func (driver *Runtime) recall(target *r.Target) reading {
	members := make([]api.Member, len(target.Endpoints))
	for i := range target.Endpoints {
		members[i] = identity(&target.Endpoints[i].Member)
	}
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if known := driver.readings[members[0].Pod.UID]; slices.Equal(known.members, members) {
		return known
	}
	return reading{members: members}
}

func (driver *Runtime) remember(target *r.Target, known reading) {
	driver.mu.Lock()
	defer driver.mu.Unlock()
	if len(driver.readings) >= maxReadings {
		clear(driver.readings)
	}
	driver.readings[target.Endpoints[0].Member.Pod.UID] = known
}

// probe reads a health route. A refused connection is not proof of an exit.
func (driver *Runtime) probe(ctx context.Context, url string) string {
	_, code, err := driver.call(ctx, http.MethodGet, url, false, nil)
	switch {
	case err != nil:
		return r.Unknown
	case code == http.StatusOK:
		return r.Serving
	case code == http.StatusServiceUnavailable:
		return r.Waiting
	}
	return r.Unknown
}

func (driver *Runtime) Plan(in r.Input) r.Decision {
	switch {
	case in.Target == nil || in.Target.Engine != engineName:
		return block("EngineMismatch")
	case !driver.enabled || !in.Target.Recover:
		return block("ObserveOnly")
	case in.Target.Model == "":
		return block("ModelMissing")
	}
	return plan(&in, int32(driver.options.APIPort)) //nolint:gosec // NewRuntime bounds the port.
}

// Dispatch always refuses. SGLang accepts no request that recovers a rank, and
// its resize request is rejected while a rank is inactive.
func (*Runtime) Dispatch(context.Context, r.Input) error { return errUnsupported }

// Verify pins one completion to every data parallel rank. A reply names its
// rank, and SGLang refuses a pin to an inactive rank.
func (driver *Runtime) Verify(ctx context.Context, in r.Input, desired []api.Member) error {
	if !driver.enabled || in.Target == nil || in.Target.Engine != engineName || !in.Target.Recover ||
		in.State == nil || in.Snapshot == nil || !serving(in.Snapshot) {
		return errUnsupported
	}
	current, ok := in.Snapshot.Engine.(*report)
	if !ok || current == nil || layout(current, in.Target) != "" || len(desired) != current.Nodes {
		return errUnsupported
	}
	for index := range desired {
		m := &desired[index]
		want := 0
		if m.Slot == 0 {
			want = driver.options.APIPort
		}
		if !bound(in.Target, m) || int(m.Port) != want || int(m.Slot) != index {
			return errUnsupported
		}
	}
	// A worker can take arbitrarily long to rejoin. A healthy scheduler
	// report cached before confirmation is not proof of recovery.
	if len(in.State.Admitted) > 0 && !slices.Equal(in.State.Admitted, desired) {
		fresh := *in.Snapshot
		fresh.Engine = driver.inspect(ctx, in.Target, true)
		in.Snapshot = &fresh
		decision := driver.Plan(in)
		if decision.Kind != r.Ready || !slices.Equal(decision.Admitted, desired) {
			return errUnsupported
		}
	}
	perNode := current.DPRanks / current.Nodes
	errs := make([]error, len(desired)*perNode)
	var wg sync.WaitGroup
	for index := range desired {
		for local := range perNode {
			wg.Go(func() {
				rank := int(desired[index].Slot)*perNode + local
				if !driver.generate(ctx, in.Target.Endpoints[0].IP, rank) {
					errs[index*perNode+local] = fmt.Errorf("data parallel rank %d failed direct verification", rank)
				}
			})
		}
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (driver *Runtime) generate(ctx context.Context, ip string, rank int) bool {
	const tokens = 8
	payload := map[string]any{
		"input_ids": []int{0}, "routed_dp_rank": rank,
		"sampling_params": map[string]any{"max_new_tokens": tokens, "temperature": 0, "ignore_eos": true},
	}
	data, code, err := driver.call(ctx, http.MethodPost, driver.leaderURL(ip, "/generate"), true, payload)
	var reply struct {
		Meta struct {
			Rank   *int `json:"dp_rank"`
			Tokens int  `json:"completion_tokens"`
			Finish struct {
				Type string `json:"type"`
			} `json:"finish_reason"`
		} `json:"meta_info"`
	}
	return err == nil && code == http.StatusOK && json.Unmarshal(data, &reply) == nil && reply.Meta.Rank != nil &&
		*reply.Meta.Rank == rank && reply.Meta.Tokens == tokens && reply.Meta.Finish.Type == "length"
}

func bound(target *r.Target, member *api.Member) bool {
	if member.Slot < 0 || int(member.Slot) >= len(target.Endpoints) || member.Pod.UID == "" {
		return false
	}
	ep := &target.Endpoints[member.Slot]
	return ep.IP != "" && !ep.Absent && !ep.Terminal && identity(&ep.Member) == identity(member)
}

func identity(member *api.Member) api.Member {
	same := *member
	same.Port = 0
	return same
}
