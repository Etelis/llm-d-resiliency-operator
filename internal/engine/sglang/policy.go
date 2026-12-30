// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package sglang

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const (
	formatVersion = 1
	idle          = "idle"
)

// checkpoint is the SGLang part of a replica's durable state.
type checkpoint struct {
	Version int `json:"version"`
	Width   int `json:"width"`
	DPRanks int `json:"dp_ranks"`
	// Restarts counts restarted workers that SGLang took back.
	Restarts int `json:"restarts,omitempty"`
}

func decodeState(data string) (checkpoint, error) {
	var saved checkpoint
	decoder := json.NewDecoder(bytes.NewReader([]byte(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&saved); err != nil {
		return saved, err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) || saved.Version != formatVersion {
		return saved, errUnsupported
	}
	return saved, nil
}

func wait(reason string) r.Decision  { return r.Decision{Kind: r.Wait, Reason: reason} }
func block(reason string) r.Decision { return r.Decision{Kind: r.Block, Reason: reason} }

// layout reports why this deployment cannot use native rank recovery.
func layout(current *report, target *r.Target) string {
	nodes := len(target.Endpoints)
	switch {
	case current.Model != target.Model:
		return "ModelMismatch"
	case current.Backend == nil || *current.Backend != "mooncake" || current.Exchange != "mooncake":
		return "NativeRecoveryUnsupported"
	case current.MaxWidth != nil:
		return "NativeResizeUnsupported"
	case nodes < 2 || current.Nodes != nodes || current.NodeRank != 0 || current.DPSize != 1 ||
		current.DPRanks < nodes || current.DPRanks%nodes != 0 || current.Width < current.DPRanks ||
		current.Width%current.DPRanks != 0:
		return "UnsupportedLayout"
	}
	return ""
}

func resized(state *scaleState, width int) bool {
	return state.Pending != nil || state.Phase != idle || state.Width != width
}

// healthy returns a decision without a kind when every data parallel rank
// answered and none of them misses a peer.
func healthy(current *report) r.Decision {
	if current.Backend == nil || len(current.States) != current.DPRanks {
		return wait("ObservationIncomplete")
	}
	for i := range current.States {
		state := &current.States[i]
		if resized(&state.scaleState, current.Width) {
			return block("NativeResizeUnsupported")
		}
		if state.Error != nil && *state.Error != "" {
			return block("NativeFailure")
		}
		if state.Changing {
			return wait("RanksInactive")
		}
	}
	return r.Decision{}
}

func plan(in *r.Input, port int32) r.Decision {
	if !readable(in) {
		return wait("ObservationIncomplete")
	}
	st := in.State
	// SGLang never takes a command and IRO never records a reduced cohort.
	if st.Pending != nil && st.Pending.Kind != r.Publish || st.Excluded != nil {
		return block("InvalidCheckpoint")
	}
	worker, hold := members(in)
	if hold.Kind == "" {
		hold = service(in)
	}
	if hold.Kind != "" {
		return hold
	}
	current, ok := in.Snapshot.Engine.(*report)
	if !ok || current == nil {
		return wait("LeaderUnreadable")
	}
	if reason := layout(current, in.Target); reason != "" {
		return block(reason)
	}
	resize := &current.Resize
	if resize.Changing || resized(&resize.scaleState, current.Width) || resize.Error != nil ||
		resize.Operation != nil || len(resize.Retired) != 0 || len(resize.Safe) != 0 {
		return block("NativeResizeUnsupported")
	}
	if hold = healthy(current); hold.Kind != "" {
		return hold
	}
	saved := checkpoint{Version: formatVersion, Width: current.Width, DPRanks: current.DPRanks}
	if len(st.Admitted) == 0 {
		return ready(in, &saved, port, "ServingFull")
	}
	before, err := decodeState(st.EngineState)
	if err != nil {
		return block("InvalidEngineState")
	}
	saved.Restarts = before.Restarts
	if saved != before {
		return block("InvalidCheckpoint")
	}
	if worker == 0 {
		return ready(in, &saved, port, "ServingFull")
	}
	if !in.Confirmed {
		return wait("ConfirmingRestart")
	}
	saved.Restarts++
	return ready(in, &saved, port, "NativeRejoin")
}

func readable(in *r.Input) bool {
	if in.State == nil || in.Snapshot == nil {
		return false
	}
	snap, size := in.Snapshot, len(in.Target.Endpoints)
	if size == 0 || snap.Expected != size || len(snap.Samples) != size {
		return false
	}
	for i := range snap.Samples {
		member := snap.Samples[i].Member
		if int(member.Slot) != i || identity(&member) != identity(&in.Target.Endpoints[i].Member) {
			return false
		}
	}
	return true
}

// members compares the admitted roster with the live one. It returns the slot
// of the only worker whose container the kubelet replaced, or zero.
func members(in *r.Input) (int, r.Decision) {
	st := in.State
	if len(st.Admitted) == 0 {
		if st.EngineState != "" {
			return 0, block("InvalidCheckpoint")
		}
		return 0, r.Decision{}
	}
	if len(st.Admitted) != len(in.Snapshot.Samples) {
		return 0, block("InvalidCheckpoint")
	}
	worker := 0
	for i := range st.Admitted {
		old, live := &st.Admitted[i], &in.Snapshot.Samples[i].Member
		switch {
		case int(old.Slot) != i || (i == 0) != (old.Port > 0):
			return 0, block("InvalidCheckpoint")
		case identity(old) == identity(live):
		case i == 0:
			return 0, block("LeaderIdentityChanged")
		case !restarted(old, live):
			return 0, block("MemberIdentityChanged")
		case worker > 0:
			return 0, block("AdditionalLoss")
		default:
			worker = i
		}
	}
	if worker > 0 {
		return worker, unsettled(in, worker)
	}
	return 0, r.Decision{}
}

// unsettled holds a changed identity while any other change is under way.
func unsettled(in *r.Input, worker int) r.Decision {
	ep := &in.Target.Endpoints[worker]
	switch {
	case in.State.Pending != nil || in.State.GrowthClaim != "":
		return wait("ActionPending")
	case !ep.PortsSet || ep.Ports != "":
		return block("WorkerPortOpen")
	}
	return r.Decision{}
}

// restarted reports that the kubelet replaced the container of the same Pod,
// which it does only after the earlier container exited.
func restarted(old, live *api.Member) bool {
	return old.Slot == live.Slot && old.Pod == live.Pod && old.Pod.UID != "" && old.Address == live.Address &&
		live.RestartCount > old.RestartCount && old.ContainerID != "" && live.ContainerID != "" && live.ContainerID != old.ContainerID
}

// service waits until the API server and every worker answer. SGLang masks a
// lost node and readmits its restarted ranks without help. A worker answers
// only after its ranks have joined.
func service(in *r.Input) r.Decision {
	for i := range in.Snapshot.Samples {
		sample := &in.Snapshot.Samples[i]
		switch {
		case sample.State == r.Serving && sample.Member.Pod.UID != "" && sample.Member.ContainerID != "":
		case i == 0 && sample.State == r.Terminal:
			return block("LeaderLost")
		case i == 0:
			return wait("LeaderNotReady")
		case sample.State == r.Terminal:
			return wait("AwaitingWorkerRestart")
		default:
			return wait("AwaitingWorker")
		}
	}
	return r.Decision{}
}

func ready(in *r.Input, saved *checkpoint, port int32, reason string) r.Decision {
	state, err := json.Marshal(saved)
	if err != nil {
		return block("InvalidEngineState")
	}
	decision := r.Decision{Kind: r.Ready, Reason: reason, State: string(state)}
	for i := range in.Snapshot.Samples {
		member := identity(&in.Snapshot.Samples[i].Member)
		if i == 0 {
			member.Port = port
		}
		decision.Admitted = append(decision.Admitted, member)
	}
	return decision
}
