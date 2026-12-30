// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const (
	engineName  = "vllm"
	maxInFlight = 32
	maxID       = 128
)

var (
	errUnsupported = errors.New("unsupported recovery request")
	errStale       = errors.New("recovery command no longer applies")
)

// Runtime recovers one enrolled replica through the vLLM fault tolerance API.
type Runtime struct {
	engine  *Engine
	open    *Engine
	enabled bool
	missing string
	slots   chan struct{}
}

func NewRuntime(opts *Options, enabled bool, guard func(http.RoundTripper) http.RoundTripper) (*Runtime, error) {
	if opts == nil || enabled && guard == nil {
		return nil, errUnsupported
	}
	driver, err := opts.New()
	if err != nil {
		return nil, err
	}
	engine, ok := driver.(*Engine)
	if !ok {
		return nil, errUnsupported
	}
	transport, ok := engine.client.Transport.(*http.Transport)
	if !ok {
		return nil, errUnsupported
	}
	transport.Proxy = nil
	// A reused connection could make the transport resend a command.
	transport.DisableKeepAlives = true
	engine.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	engine.client.Timeout = opts.Timeout
	if guard != nil {
		engine.client.Transport = guard(transport)
	}
	runtime := &Runtime{
		engine: engine, open: &Engine{options: engine.options, client: engine.client},
		enabled: enabled, slots: make(chan struct{}, maxInFlight),
	}
	switch {
	case opts.RanksPerPod != 1:
		runtime.missing = "UnsupportedRanksPerPod"
	case engine.apiKey == "":
		runtime.missing = "EngineCredentialMissing"
	}
	return runtime, nil
}

func (driver *Runtime) unsupported(target *r.Target) string {
	switch {
	case target == nil || target.Engine != engineName:
		return "EngineMismatch"
	case !driver.enabled || !target.Recover:
		return "ObserveOnly"
	case target.Model == "":
		return "ModelMissing"
	}
	return driver.missing
}

func (driver *Runtime) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	size := len(target.Endpoints)
	reports := make([]rank, size)
	snap := &r.Snapshot{Expected: size, Samples: make([]r.Sample, size), Engine: reports}
	var wg sync.WaitGroup
	for index := range target.Endpoints {
		ep := &target.Endpoints[index]
		snap.Samples[index] = r.Sample{Member: ep.Member, State: r.Unknown}
		switch {
		case ep.Terminal:
			snap.Samples[index].State = r.Terminal
			continue
		case ep.Absent || ep.IP == "":
			snap.Samples[index].State = r.Missing
			continue
		case driver.engine.options.RanksPerPod != 1:
			continue
		}
		wg.Go(func() {
			select {
			case driver.slots <- struct{}{}:
				defer func() { <-driver.slots }()
			case <-ctx.Done():
				return
			}
			reader := driver.open
			if target.Recover {
				reader = driver.engine
			}
			current := &reports[index]
			current.Rank, current.Address = index, driver.address(ep)
			reader.read(ctx, current)
			snap.Samples[index].State = sampleState(current)
		})
	}
	wg.Wait()
	return snap
}

// sampleState never turns a timeout or an unrecognized reply into a loss.
func sampleState(report *rank) string {
	switch {
	case report.FTState != "" && report.FTState != ftRecovering && report.FTState != ftFailed:
		return r.Unknown
	case report.dead():
		return r.Terminal
	case !report.Reached || report.Health != http.StatusOK || !coherent(report):
		return r.Unknown
	case report.Status == "healthy":
		return r.Serving
	case report.Status == "diagnosing":
		return r.Diagnosing
	case report.Status == "unhealthy" && report.FaultInfo == "FaultTolerancePause":
		return r.Paused
	case report.Status == "unhealthy":
		return r.Waiting
	}
	return r.Unknown
}

// coherent rejects combinations that prove nothing. For example, vLLM marks a
// healthy rank as failed when it refuses a recovery request.
func coherent(report *rank) bool {
	if report.FTState == "" {
		return report.RequestID == ""
	}
	if report.RequestID == "" || len(report.RequestID) > maxID {
		return false
	}
	return report.Status == "unhealthy" && (report.FTState == ftRecovering || report.FTState == ftFailed)
}

func (driver *Runtime) address(ep *r.Endpoint) string {
	return net.JoinHostPort(ep.IP, strconv.Itoa(driver.engine.options.APIPort))
}

func (driver *Runtime) Plan(in r.Input) r.Decision {
	if reason := driver.unsupported(in.Target); reason != "" {
		return block(reason)
	}
	return plan(&in, int32(driver.engine.options.APIPort)) //nolint:gosec // New bounds the port.
}

// Dispatch sends one command to each recipient once. It repeats the plan on
// the final observation, so a changed engine or member cancels the command.
func (driver *Runtime) Dispatch(ctx context.Context, in r.Input) error {
	if driver.unsupported(in.Target) != "" || in.State == nil {
		return errUnsupported
	}
	action := in.State.Pending
	if action == nil || action.Kind != r.Command || !action.Issued || action.ID == "" || len(action.ID) > maxID ||
		!time.Now().Before(action.Deadline.Time) {
		return errUnsupported
	}
	before := in
	before.State = in.State.DeepCopy()
	before.State.Pending = nil
	// Confirmation preceded the checkpoint. The plan still needs terminal evidence here.
	before.Confirmed = true
	fresh := driver.Plan(before)
	if fresh.Kind != r.Command || fresh.Payload != action.Payload || fresh.Removing != action.Removing {
		return errStale
	}
	cmd, err := decodeCommand(action.Payload)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, action.Deadline.Time)
	defer cancel()
	params := map[string]any{}
	if cmd.Instruction == scaleDown {
		params["removed_dp_ranks"] = cmd.Removed
	}
	body := map[string]any{"instruction": cmd.Instruction, "params": params, "request_id": action.ID}
	errs := make([]error, len(cmd.Recipients))
	var wg sync.WaitGroup
	for index, slot := range cmd.Recipients {
		wg.Go(func() {
			address := driver.address(&in.Target.Endpoints[slot])
			data, code, err := driver.engine.call(ctx, http.MethodPost, address, "/v1/fault_tolerance/apply", body)
			var receipt struct {
				ID string `json:"request_id"`
			}
			if err != nil || code != http.StatusAccepted || json.Unmarshal(data, &receipt) != nil || receipt.ID != action.ID {
				errs[index] = fmt.Errorf("%s to member %d unconfirmed", cmd.Instruction, slot)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Verify needs one completion from every desired rank.
func (driver *Runtime) Verify(ctx context.Context, in r.Input, desired []api.Member) error {
	if driver.unsupported(in.Target) != "" || len(desired) == 0 {
		return errUnsupported
	}
	for index := range desired {
		if m := &desired[index]; !bound(in.Target, m) || int(m.Port) != driver.engine.options.APIPort {
			return errUnsupported
		}
	}
	payload := map[string]any{
		"model": in.Target.Model, "prompt": "ping", "temperature": 0, "max_tokens": 8, "ignore_eos": true,
	}
	errs := make([]error, len(desired))
	var wg sync.WaitGroup
	for index := range desired {
		wg.Go(func() {
			slot := desired[index].Slot
			address := driver.address(&in.Target.Endpoints[slot])
			data, code, err := driver.engine.call(ctx, http.MethodPost, address, "/v1/completions", payload)
			if err != nil || code != http.StatusOK || !r.ValidCompletion(data) {
				errs[index] = fmt.Errorf("member %d failed direct verification", slot)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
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
