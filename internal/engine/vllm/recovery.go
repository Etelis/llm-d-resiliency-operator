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
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type LiveOptions struct {
	Enabled         bool
	Bootstrap       bool
	LauncherKeyFile string
	LauncherPort    int
	RPCPort         int
}

type Runtime struct {
	launcher     *Engine
	bootstrap    bool
	engine       *Engine
	launcherPort int
	rpcPort      int
	slots        chan struct{}
	enabled      bool
}

var errUnsupported = errors.New("unsupported recovery request")

func NewRuntime(opts *Options, live LiveOptions,
	guard func(http.RoundTripper) http.RoundTripper,
) (*Runtime, error) {
	launcherPort, rpcPort, enabled := live.LauncherPort, live.RPCPort, live.Enabled
	if opts == nil || opts.RanksPerPod != 1 || !validPort(launcherPort) || !validPort(rpcPort) || live.Bootstrap && !enabled ||
		enabled && (guard == nil || opts.APIKeyFile == "" || launcherPort == opts.APIPort) {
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
	transport.DisableKeepAlives = true
	engine.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	engine.client.Timeout = opts.Timeout
	if guard != nil {
		engine.client.Transport = guard(transport)
	}
	launcher := *engine
	if enabled {
		data, err := os.ReadFile(live.LauncherKeyFile)
		if err != nil {
			return nil, err
		}
		launcher.apiKey = strings.TrimSpace(string(data))
		if launcher.apiKey == "" || launcher.apiKey == engine.apiKey || strings.ContainsAny(launcher.apiKey, "\r\n") {
			return nil, errors.New("launcher needs its own single-line key")
		}
	}
	return &Runtime{
		launcher: &launcher, bootstrap: live.Bootstrap,
		engine: engine, launcherPort: launcherPort, rpcPort: rpcPort, enabled: enabled,
		slots: make(chan struct{}, 32),
	}, nil
}

type launcherStatus struct {
	Protocol int       `json:"protocol"`
	UID      types.UID `json:"pod_uid"`
	Rank     *int32    `json:"rank"`
	Size     int       `json:"size"`
	Local    int       `json:"local_dp_size"`
	State    string    `json:"state"`
	ID       string    `json:"request_id"`
}

func (driver *Runtime) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	snap := &r.Snapshot{Expected: len(target.Endpoints), Samples: make([]r.Sample, len(target.Endpoints))}
	var wg sync.WaitGroup
	for index := range target.Endpoints {
		wg.Go(func() {
			select {
			case driver.slots <- struct{}{}:
				defer func() { <-driver.slots }()
			case <-ctx.Done():
				snap.Samples[index] = r.Sample{Member: target.Endpoints[index].Member, State: r.Unknown}
				return
			}
			snap.Samples[index] = driver.observe(ctx, target, index)
		})
	}
	wg.Wait()
	return snap
}

func (driver *Runtime) observe(ctx context.Context, target *r.Target, index int) r.Sample {
	ep := &target.Endpoints[index]
	sample := r.Sample{Member: ep.Member, State: r.Unknown}
	if ep.IP == "" {
		sample.State = r.Missing
		return sample
	}
	var launcher launcherStatus
	if driver.enabled && target.Recover {
		addr := net.JoinHostPort(ep.IP, strconv.Itoa(driver.launcherPort))
		data, code, err := driver.launcher.call(ctx, http.MethodGet, addr, "/ranks/"+strconv.Itoa(index), nil)
		if err == nil && code == http.StatusOK && json.Unmarshal(data, &launcher) == nil && launcher.Protocol == 1 &&
			launcher.UID == ep.Member.Pod.UID &&
			launcher.Rank != nil && *launcher.Rank == ep.Member.Slot && launcher.Size == len(target.Endpoints) && launcher.Local == 1 {
			switch {
			case launcher.State == "standby" && launcher.ID == "":
				sample.State, sample.LayoutVerified = r.Standby, true
				sample.CanBootstrap = driver.bootstrap
				return sample
			case (launcher.State == "dead" || launcher.State == "started") && launcher.ID != "" && len(launcher.ID) <= 128:
				sample.Member.Instance = launcher.ID
				sample.CanBootstrap = driver.bootstrap
				sample.LayoutVerified = true
				if launcher.State == "dead" {
					sample.State = r.Terminal
					return sample
				}
			}
		}
	}
	if driver.enabled && target.Recover && !sample.LayoutVerified {
		return sample
	}
	current := &rank{Rank: index, Address: driver.address(ep)}
	probe := *driver.engine
	if driver.enabled && !target.Recover {
		probe.apiKey = ""
	}
	probe.read(ctx, current)
	if !current.Reached {
		if sample.LayoutVerified {
			sample.State = r.Starting
		}
		return sample
	}
	if len(current.RequestID) > 128 {
		return sample
	}
	sample.CommandID = current.RequestID
	switch current.FTState {
	case "completed":
		sample.CommandState = r.Succeeded
	case "recovering":
		sample.CommandState = r.Running
	case "failed":
		sample.CommandState = r.Failed
	case "":
	default:
		return sample
	}
	switch {
	case current.Status == "dead":
		sample.State = r.Terminal
	case current.serving():
		sample.State = r.Serving
	case current.Status == "diagnosing":
		sample.State = r.Diagnosing
	case current.Status == "unhealthy" && current.Health == http.StatusOK:
		sample.SuspectWorker = suspect(current.Mask, len(target.Endpoints))
		sample.State = r.Waiting
		if current.FaultInfo == "FaultTolerancePause" {
			sample.State = r.Paused
		}
	}
	return sample
}

func suspect(mask []int, size int) int {
	if mask == nil {
		return 0
	}
	if len(mask) != size {
		return -1
	}
	var slot int
	for i, bit := range mask {
		if bit == 0 {
			continue
		}
		if bit != 1 || i == 0 || slot != 0 {
			return -1
		}
		slot = i
	}
	return slot
}

func (driver *Runtime) address(ep *r.Endpoint) string {
	return net.JoinHostPort(ep.IP, strconv.Itoa(driver.engine.options.APIPort))
}

func bound(target *r.Target, m *api.Member) bool {
	if m.Slot < 0 || int(m.Slot) >= len(target.Endpoints) {
		return false
	}
	ep := &target.Endpoints[m.Slot]
	expected := *m
	expected.Instance = ""
	return ep.IP != "" && ep.Member == expected && expected.Pod.UID != ""
}

//nolint:gocritic // The wire request includes the instruction, parameters and recipients.
func instruction(status *api.GroupStatus) (string, map[string]any, []api.Member, error) {
	action := status.Pending
	params := map[string]any{}
	switch action.Kind {
	case r.Pause:
		peers := make([]api.Member, 0, len(action.Participants))
		for _, m := range action.Target {
			if slices.Contains(action.Participants, m.Slot) {
				peers = append(peers, m)
			}
		}
		if len(peers) == len(action.Participants) {
			return "pause", params, peers, nil
		}
	case r.ScaleDown:
		if len(status.Admitted) != len(action.Target)+1 {
			break
		}
		for _, m := range status.Admitted {
			if slices.Contains(action.Target, m) {
				continue
			}
			if m.Slot <= 0 || int(m.Slot) >= len(status.Admitted) ||
				!slices.Equal(slices.Delete(slices.Clone(status.Admitted), int(m.Slot), int(m.Slot)+1), action.Target) {
				break
			}
			params["removed_dp_ranks"] = []int32{m.Slot}
			return "scale_down", params, action.Target, nil
		}
	case r.ScaleUp:
		if status.Excluded == nil || len(status.Admitted)+1 != len(action.Target) {
			break
		}
		params["new_data_parallel_size"] = len(action.Target)
		return "scale_up", params, status.Admitted, nil
	}
	return "", nil, nil, errUnsupported
}

func (driver *Runtime) Dispatch(ctx context.Context, target *r.Target, status *api.GroupStatus) error {
	action := status.Pending
	if !driver.enabled || !target.Recover || action == nil || !action.Issued || action.ID == "" || status.DrainID == "" {
		return errUnsupported
	}
	kind, params, peers, err := instruction(status)
	if err != nil || len(peers) == 0 {
		return errUnsupported
	}
	for index := range peers {
		if !bound(target, &peers[index]) || peers[index].Instance == "" || index > 0 && peers[index-1].Slot >= peers[index].Slot {
			return errUnsupported
		}
	}
	body := map[string]any{"instruction": kind, "params": params, "request_id": action.ID}
	errs := make([]error, len(peers))
	var wg sync.WaitGroup
	for index := range peers {
		wg.Go(func() {
			endpoint := &target.Endpoints[peers[index].Slot]
			data, code, err := driver.engine.call(ctx, http.MethodPost, driver.address(endpoint), "/v1/fault_tolerance/apply", body)
			var receipt struct {
				ID string `json:"request_id"`
			}
			if err != nil || code != http.StatusAccepted || json.Unmarshal(data, &receipt) != nil || receipt.ID != action.ID {
				errs[index] = fmt.Errorf("instruction to member %d unconfirmed", peers[index].Slot)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// The launcher accepts only an identical request for the same Pod and launch ID.
func (driver *Runtime) Launch(ctx context.Context, target *r.Target, status *api.GroupStatus) error {
	action, lost := status.Pending, status.Excluded
	if action != nil && action.Kind == r.Bootstrap {
		return driver.start(ctx, target, status)
	}
	if !driver.enabled || !target.Recover || action == nil || !action.Issued || action.Kind != r.ScaleUp ||
		action.ID == "" || lost == nil || lost.Slot < 1 || int(lost.Slot) >= len(action.Target) || len(status.Admitted) == 0 {
		return errUnsupported
	}
	joining, first := &action.Target[lost.Slot], &status.Admitted[0]
	if !bound(target, joining) || joining.Pod.UID == lost.Pod.UID || joining.Slot != lost.Slot ||
		!bound(target, first) || first.Slot != 0 {
		return errUnsupported
	}
	return driver.launch(ctx, target, joining, action.ID, false)
}

func (driver *Runtime) start(ctx context.Context, target *r.Target, status *api.GroupStatus) error {
	action := status.Pending
	if !driver.enabled || !driver.bootstrap || !target.Recover || action.ID == "" || status.DrainID != action.ID ||
		status.Excluded != nil || len(status.Admitted) > 0 || len(action.Target) != len(target.Endpoints) || len(action.Target) < 2 {
		return errUnsupported
	}
	for index := range action.Target {
		member := &action.Target[index]
		if int(member.Slot) != index || member.Instance != "" || member.RestartCount != 0 || !bound(target, member) ||
			target.Endpoints[index].IP != member.Address {
			return errUnsupported
		}
	}
	for index := range action.Target {
		if err := driver.launch(ctx, target, &action.Target[index], action.ID, true); err != nil {
			return err
		}
	}
	return nil
}

func (driver *Runtime) launch(ctx context.Context, target *r.Target, member *api.Member, id string, initial bool) error {
	addr := net.JoinHostPort(target.Endpoints[member.Slot].IP, strconv.Itoa(driver.launcherPort))
	body := map[string]any{
		"request_id": id, "pod_uid": member.Pod.UID, "master_ip": target.Endpoints[0].IP,
		"rpc_port": driver.rpcPort, "initial": initial,
	}
	_, code, err := driver.launcher.call(ctx, http.MethodPost, addr, fmt.Sprintf("/ranks/%d", member.Slot), body)
	if err != nil || code != http.StatusAccepted {
		return errors.New("standby launch unconfirmed")
	}
	return nil
}

func (driver *Runtime) Verify(ctx context.Context, target *r.Target, members []api.Member) error {
	if !driver.enabled || !target.Recover || target.Model == "" || len(members) == 0 {
		return errUnsupported
	}
	for index := range members {
		if !bound(target, &members[index]) || members[index].Instance == "" {
			return errUnsupported
		}
	}
	payload := map[string]any{"model": target.Model, "prompt": "ping", "temperature": 0, "max_tokens": 8, "ignore_eos": true}
	errs := make([]error, len(members))
	var wg sync.WaitGroup
	for index, m := range members {
		wg.Go(func() {
			addr := driver.address(&target.Endpoints[m.Slot])
			data, code, err := driver.engine.call(ctx, http.MethodPost, addr, "/v1/completions", payload)
			if err != nil || code != http.StatusOK || !r.ValidCompletion(data) {
				errs[index] = fmt.Errorf("member %d failed direct verification", m.Slot)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
