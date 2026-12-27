// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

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
	Protocol  int       `json:"protocol"`
	Boot      string    `json:"launcher_id"`
	Qualified bool      `json:"qualified"`
	UID       types.UID `json:"pod_uid"`
	Rank      *int32    `json:"rank"`
	Size      int       `json:"size"`
	Local     int       `json:"local_dp_size"`
	State     string    `json:"state"`
	ID        string    `json:"request_id"`
}

func peers(target *r.Target, slot int32) []string {
	result := make([]string, 0, len(target.Endpoints)-1)
	for i := range target.Endpoints {
		ep := &target.Endpoints[i]
		if ep.Member.Slot != slot {
			result = append(result, ep.IP)
		}
	}
	return result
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
	authenticated := target.Recover || ep.ReadInstance != ""
	if driver.enabled && authenticated {
		var launcher launcherStatus
		addr := net.JoinHostPort(ep.IP, strconv.Itoa(driver.launcherPort))
		path := "/ranks/" + strconv.Itoa(index)
		if ep.Member.Instance == "" && ep.ReadInstance == "" {
			path += "?" + url.Values{"model": {target.Model}, "peer": peers(target, ep.Member.Slot)}.Encode()
		}
		data, code, err := driver.launcher.call(ctx, http.MethodGet, addr, path, nil)
		if err != nil || code != http.StatusOK || json.Unmarshal(data, &launcher) != nil || launcher.Protocol != 2 ||
			launcher.Boot == "" || len(launcher.Boot) > 64 ||
			launcher.UID != ep.Member.Pod.UID || launcher.Rank == nil || *launcher.Rank != ep.Member.Slot ||
			launcher.Size != len(target.Endpoints) || launcher.Local != 1 ||
			ep.ReadInstance != "" && ep.ReadInstance != launcher.ID {
			return sample
		}
		sample.Member.LauncherID = launcher.Boot
		switch {
		case launcher.State == "standby" && launcher.ID == "" && launcher.Qualified:
			sample.State = r.Standby
		case (launcher.State == "dead" || launcher.State == "started") && launcher.ID != "" && len(launcher.ID) <= 128:
			sample.Member.Instance = launcher.ID
			if launcher.State == "dead" {
				sample.State = r.Terminal
			}
		default:
			return sample
		}
		sample.LayoutVerified = true
		sample.CanBootstrap = driver.bootstrap && target.Recover
		if launcher.State != "started" {
			return sample
		}
	}
	current := &rank{Rank: index, Address: driver.address(ep), LookupID: target.LookupID}
	probe := *driver.engine
	if driver.enabled && !authenticated {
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
	if driver.enabled && target.Recover {
		proof := current.Proof
		if proof.PodUID != string(sample.Member.Pod.UID) || proof.LauncherID != sample.Member.LauncherID ||
			proof.Instance != sample.Member.Instance || proof.Epoch == "" || len(proof.Epoch) > 128 || len(proof.Digest) != 64 {
			return sample
		}
		sample.MembershipEpoch, sample.RosterDigest, sample.Pristine = proof.Epoch, proof.Digest, proof.Pristine
		sample.TargetDigest, sample.PauseID, sample.ActiveID = proof.Target, proof.Pause, proof.Active
		if proof.Absent == target.LookupID {
			sample.AbsentID = proof.Absent
		}
	}
	sample.CommandID = current.RequestID
	switch current.FTState {
	case "completed":
		sample.CommandState = r.Succeeded
	case "recovering", "prepared":
		sample.CommandState = r.Running
		sample.Prepared = current.FTState == "prepared"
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
	expected.Instance, expected.LauncherID = "", ""
	return ep.IP != "" && ep.Member == expected && expected.Pod.UID != ""
}

//nolint:gocritic // The wire request includes the instruction, parameters and recipients.
func instruction(status *api.ReplicaStatus) (string, map[string]any, []api.Member, error) {
	action := status.Pending
	params := map[string]any{}
	switch action.Kind {
	case r.Pause:
		peers := make([]api.Member, 0, len(action.Participants))
		for _, m := range r.Survivors(status) {
			if slices.Contains(action.Participants, m.Slot) {
				peers = append(peers, m)
			}
		}
		if len(peers) > 0 && len(peers) == len(action.Participants) {
			return "pause", params, peers, nil
		}
	case r.ScaleDown:
		if peers := r.Survivors(status); len(peers) > 0 {
			params["removed_dp_ranks"] = []int32{action.Removing}
			return "scale_down", params, peers, nil
		}
	case r.ScaleUp:
		if status.Excluded == nil || len(action.Joining) != 1 || action.Joining[0].Slot != status.Excluded.Slot {
			break
		}
		params["new_data_parallel_size"] = len(status.Admitted) + 1
		return "scale_up", params, status.Admitted, nil
	}
	return "", nil, nil, errUnsupported
}

func (driver *Runtime) Dispatch(ctx context.Context, target *r.Target, status *api.ReplicaStatus) error {
	action := status.Pending
	if !driver.enabled || !target.Recover || action == nil || !action.Issued || action.ID == "" || status.DrainID == "" {
		return errUnsupported
	}
	kind, params, peers, err := instruction(status)
	if err != nil || len(peers) == 0 || action.LaunchAuthorized || !r.DispatchBound(status, time.Now()) {
		return errUnsupported
	}
	if len(action.RetrySlots) > 0 {
		if target.LookupID != action.ID {
			return errUnsupported
		}
		filtered := make([]api.Member, 0, len(action.RetrySlots))
		for _, peer := range peers {
			if slices.Contains(action.RetrySlots, peer.Slot) {
				filtered = append(filtered, peer)
			}
		}
		if len(filtered) != len(action.RetrySlots) {
			return errUnsupported
		}
		peers = filtered
	}
	if action.Kind == r.ScaleUp && (!bound(target, &action.Joining[0]) || action.Joining[0].LauncherID == "") {
		return errUnsupported
	}
	for index := range peers {
		if !bound(target, &peers[index]) || peers[index].Instance == "" || peers[index].LauncherID == "" ||
			index > 0 && peers[index-1].Slot >= peers[index].Slot {
			return errUnsupported
		}
	}
	if action.Kind == r.ScaleUp {
		joining := action.Joining[0]
		params["join"] = map[string]string{
			"pod_uid": string(joining.Pod.UID), "launcher_id": joining.LauncherID,
			"epoch": action.ID, "roster_digest": action.TargetDigest,
		}
	}
	errs := make([]error, len(peers))
	var wg sync.WaitGroup
	for index := range peers {
		wg.Go(func() {
			peer := peers[index]
			endpoint := &target.Endpoints[peer.Slot]
			request := maps.Clone(params)
			request["iro"] = map[string]any{
				"pod_uid": peer.Pod.UID, "launcher_id": peer.LauncherID, "instance": peer.Instance,
				"epoch": action.ExpectedEpoch, "roster_digest": status.RosterDigest,
				"target_digest": action.TargetDigest, "deadline_us": action.Deadline.UnixMicro(),
			}
			body := map[string]any{"instruction": kind, "params": request, "request_id": action.ID}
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
func (driver *Runtime) Launch(ctx context.Context, target *r.Target, status *api.ReplicaStatus) error {
	action, lost := status.Pending, status.Excluded
	if !r.DispatchBound(status, time.Now()) {
		return errUnsupported
	}
	if action.Kind == r.Bootstrap {
		return driver.start(ctx, target, status)
	}
	if !driver.enabled || !target.Recover || !action.LaunchAuthorized || action.Kind != r.ScaleUp ||
		action.ID == "" || lost == nil || lost.Slot < 1 || len(action.Joining) != 1 || len(status.Admitted) == 0 {
		return errUnsupported
	}
	joining, first := &action.Joining[0], &status.Admitted[0]
	if !bound(target, joining) || joining.Pod.UID == lost.Pod.UID || joining.Slot != lost.Slot ||
		!bound(target, first) || first.Slot != 0 {
		return errUnsupported
	}
	return driver.launch(ctx, target, joining, action, false)
}

func (driver *Runtime) start(ctx context.Context, target *r.Target, status *api.ReplicaStatus) error {
	action := status.Pending
	if !driver.enabled || !driver.bootstrap || !target.Recover || action.ID == "" || status.DrainID != action.ID ||
		status.Excluded != nil || len(status.Admitted) > 0 || len(action.Joining) != len(target.Endpoints) || len(action.Joining) < 2 {
		return errUnsupported
	}
	for index := range action.Joining {
		member := &action.Joining[index]
		if int(member.Slot) != index || member.Instance != "" || member.LauncherID == "" ||
			member.RestartCount != 0 || !bound(target, member) ||
			target.Endpoints[index].IP != member.Address {
			return errUnsupported
		}
	}
	for index := range action.Joining {
		if err := driver.launch(ctx, target, &action.Joining[index], action, true); err != nil {
			return err
		}
	}
	return nil
}

func (driver *Runtime) launch(ctx context.Context, target *r.Target, member *api.Member, action *api.Action, initial bool) error {
	if member.LauncherID == "" || len(action.TargetDigest) != 64 || action.Deadline.IsZero() {
		return errUnsupported
	}
	addr := net.JoinHostPort(target.Endpoints[member.Slot].IP, strconv.Itoa(driver.launcherPort))
	body := map[string]any{
		"request_id": action.ID, "pod_uid": member.Pod.UID,
		"launcher_id": member.LauncherID, "roster_digest": action.TargetDigest,
		"deadline_us": action.Deadline.UnixMicro(), "model": target.Model, "peers": peers(target, member.Slot),
		"master_ip": target.Endpoints[0].IP,
		"rpc_port":  driver.rpcPort, "initial": initial,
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
