// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const (
	formatVersion = 1

	pause     = "pause"
	retry     = "retry"
	scaleDown = "scale_down"

	ftRecovering = "recovering"
	ftFailed     = "failed"
)

// checkpoint is the vLLM part of a replica's durable state.
type checkpoint struct {
	Version int `json:"version"`
	// Command is the last settled retry or scale_down. A pause leaves no ID in vLLM.
	Command string `json:"command,omitempty"`
	// Removed lists ranks that a completed scale_down took out of the engine.
	Removed []int32 `json:"removed,omitempty"`
}

type command struct {
	Version     int     `json:"version"`
	Instruction string  `json:"instruction"`
	Recipients  []int32 `json:"recipients"`
	Removed     []int32 `json:"removed,omitempty"`
}

func decode(data string, into any) error {
	decoder := json.NewDecoder(bytes.NewReader([]byte(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}

func encode(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(data)
}

func decodeState(data string) (checkpoint, error) {
	if data == "" {
		return checkpoint{Version: formatVersion}, nil
	}
	var saved checkpoint
	if err := decode(data, &saved); err != nil {
		return saved, err
	}
	if saved.Version != formatVersion || len(saved.Command) > maxID || len(saved.Removed) > 1 {
		return saved, errUnsupported
	}
	return saved, nil
}

func decodeCommand(data string) (command, error) {
	var cmd command
	if err := decode(data, &cmd); err != nil {
		return cmd, err
	}
	known := cmd.Instruction == pause || cmd.Instruction == retry || cmd.Instruction == scaleDown
	if cmd.Version != formatVersion || !known || len(cmd.Recipients) == 0 ||
		(cmd.Instruction == scaleDown) != (len(cmd.Removed) == 1) {
		return cmd, errUnsupported
	}
	return cmd, nil
}

func wait(reason string) r.Decision  { return r.Decision{Kind: r.Wait, Reason: reason} }
func block(reason string) r.Decision { return r.Decision{Kind: r.Block, Reason: reason} }

// view is one validated planning input.
type view struct {
	in      *r.Input
	reports []rank
	saved   checkpoint
	port    int32
	// roster holds the ranks the engine still counts as members.
	roster []api.Member
	lost   *api.Member
}

func plan(in *r.Input, port int32) r.Decision {
	reports, ok := readable(in)
	if !ok {
		return wait("ObservationIncomplete")
	}
	saved, err := decodeState(in.State.EngineState)
	if err != nil {
		return block("InvalidEngineState")
	}
	current := &view{in: in, reports: reports, saved: saved, port: port, lost: in.State.Excluded}
	if len(in.State.Admitted) == 0 {
		return current.admit()
	}
	if !current.members() {
		return block("InvalidCheckpoint")
	}
	action := in.State.Pending
	issued := action != nil && action.Kind == r.Command
	for i := range current.roster {
		m := &current.roster[i]
		// Kubernetes may replace the lost Pod while the survivors remove its rank.
		if issued && action.Removing == m.Slot && m.Slot > 0 {
			continue
		}
		if identity(m) != identity(&in.Snapshot.Samples[m.Slot].Member) {
			return block("MemberIdentityChanged")
		}
	}
	if issued {
		return current.progress(action)
	}
	return current.next()
}

func readable(in *r.Input) ([]rank, bool) {
	if in.State == nil || in.Snapshot == nil {
		return nil, false
	}
	snap, size := in.Snapshot, len(in.Target.Endpoints)
	reports, ok := snap.Engine.([]rank)
	if !ok || size == 0 || snap.Expected != size || len(snap.Samples) != size || len(reports) != size {
		return nil, false
	}
	for i := range snap.Samples {
		member := snap.Samples[i].Member
		if int(member.Slot) != i || identity(&member) != identity(&in.Target.Endpoints[i].Member) {
			return nil, false
		}
	}
	return reports, true
}

// members splits the admitted roster into current ranks and the one already
// removed by the engine but not yet recorded as excluded.
func (v *view) members() bool {
	st := v.in.State
	size := len(st.Admitted)
	if st.Excluded != nil {
		size++
	}
	if size != len(v.in.Target.Endpoints) {
		return false
	}
	previous := int32(-1)
	for i := range st.Admitted {
		m := st.Admitted[i]
		if m.Slot <= previous || int(m.Slot) >= size || st.Excluded != nil && m.Slot == st.Excluded.Slot {
			return false
		}
		previous = m.Slot
		if slices.Contains(v.saved.Removed, m.Slot) {
			v.lost = &st.Admitted[i]
			continue
		}
		v.roster = append(v.roster, m)
	}
	if v.lost == nil {
		return len(v.saved.Removed) == 0
	}
	return len(v.roster) > 0 && slices.Equal(v.saved.Removed, []int32{v.lost.Slot})
}

// admit accepts a first roster only when every rank serves and none reports
// an earlier recovery, which could have changed the membership.
func (v *view) admit() r.Decision {
	if v.lost != nil || v.saved.Command != "" || len(v.saved.Removed) > 0 || v.in.State.Pending != nil {
		return block("InvalidCheckpoint")
	}
	samples := v.in.Snapshot.Samples
	if len(samples) < 2 {
		return block("UnsupportedLayout")
	}
	for i := range samples {
		if v.reports[i].FTState != "" {
			return block("MembershipUnproven")
		}
	}
	for i := range samples {
		if samples[i].State != r.Serving || samples[i].Member.Pod.UID == "" {
			return wait("AwaitingInitialMembership")
		}
		v.roster = append(v.roster, samples[i].Member)
	}
	return v.ready("ServingFull")
}

func (v *view) ready(reason string) r.Decision {
	admitted := slices.Clone(v.roster)
	for i := range admitted {
		admitted[i].Port = v.port
	}
	decision := r.Decision{Kind: r.Ready, Reason: reason, State: encode(v.saved), Admitted: admitted}
	if v.lost != nil {
		lost := *v.lost
		decision.Excluded = &lost
	}
	return decision
}

func (v *view) state(slot int32) string { return v.in.Snapshot.Samples[slot].State }

// next chooses the smallest native operation the current evidence supports.
// A paused engine exits when its recovery timeout expires, so a pause is sent
// only when the instruction after it can follow at once.
func (v *view) next() r.Decision {
	var lost, healthy, faulted []int32
	unread, diagnosing := false, false
	for i := range v.roster {
		slot := v.roster[i].Slot
		if report := &v.reports[slot]; report.FTState == ftRecovering || report.RequestID != "" && report.RequestID != v.saved.Command {
			return block("ForeignCommand")
		}
		switch v.state(slot) {
		case r.Terminal:
			lost = append(lost, slot)
		case r.Serving:
			healthy = append(healthy, slot)
		case r.Waiting, r.Paused:
			faulted = append(faulted, slot)
		case r.Diagnosing:
			diagnosing = true
		default:
			unread = true
		}
	}
	if len(lost) > 0 {
		switch {
		case len(lost) == len(v.roster):
			return block("NoSurvivor")
		case lost[0] == 0:
			return block("LeaderLost")
		case len(lost) > 1 || v.lost != nil:
			return block("AdditionalLoss")
		}
	}
	switch {
	case unread:
		return r.Decision{Kind: r.Diagnose, Reason: "MemberUnreadable"}
	case diagnosing:
		return r.Decision{Kind: r.Diagnose, Reason: "EngineDiagnosing"}
	case len(lost) > 0 && !v.in.Confirmed:
		return wait("ConfirmingLoss")
	case len(lost) > 0 && len(healthy) > 0:
		return send(pause, "PausingSurvivors", healthy, lost)
	case len(lost) > 0:
		return send(scaleDown, "RemovingLostRank", faulted, lost)
	case len(faulted) == 0:
		return v.ready(v.capacity())
	case len(healthy) > 0:
		return send(pause, "PausingPeers", healthy, nil)
	}
	return send(retry, "RetryingEngine", faulted, nil)
}

func (v *view) capacity() string {
	if v.lost != nil {
		return "ServingReduced"
	}
	return "ServingFull"
}

func send(instruction, reason string, recipients, lost []int32) r.Decision {
	cmd := command{Version: formatVersion, Instruction: instruction, Recipients: recipients}
	if instruction == scaleDown {
		cmd.Removed = lost
	}
	decision := r.Decision{Kind: r.Command, Reason: reason, Payload: encode(cmd)}
	if len(lost) > 0 {
		decision.Removing = lost[0]
	}
	return decision
}

type outcome int

const (
	// unconfirmed gives no evidence that the recipient handled the command.
	unconfirmed outcome = iota
	running
	succeeded
	failure
	exited
	foreign
)

// result reads one recipient. Commands other than pause go only to unhealthy
// ranks, and vLLM returns such a rank to healthy only after a recovery round
// that every participant finished. vLLM drops the request ID at that point, so
// a healthy rank without an ID counts as success and one with another ID never does.
func (v *view) result(slot int32, instruction, id string) outcome {
	report, state := &v.reports[slot], v.state(slot)
	own := report.RequestID == id && instruction != pause
	switch {
	case state == r.Terminal:
		return exited
	case report.RequestID != "" && !own && (report.FTState == ftRecovering || report.RequestID != v.saved.Command):
		return foreign
	case state == r.Unknown || state == r.Missing:
		return unconfirmed
	case instruction == pause:
		return paused(state)
	case report.RequestID != "" && !own:
		return unconfirmed
	case report.FTState == ftRecovering || state == r.Diagnosing:
		return running
	case report.FTState == ftFailed:
		return failure
	case state == r.Serving:
		return succeeded
	}
	return unconfirmed
}

func paused(state string) outcome {
	switch state {
	case r.Waiting, r.Paused:
		return succeeded
	case r.Diagnosing:
		return running
	}
	return unconfirmed
}

func (v *view) progress(action *api.Action) r.Decision {
	cmd, err := decodeCommand(action.Payload)
	if err != nil || !v.issued(&cmd, action) {
		return block("InvalidCommand")
	}
	counts := map[outcome]int{}
	for _, slot := range cmd.Recipients {
		counts[v.result(slot, cmd.Instruction, action.ID)]++
	}
	proven := counts[succeeded] > 0
	switch {
	case counts[foreign] > 0:
		return block("ForeignCommand")
	case counts[exited] == len(cmd.Recipients):
		return block("NoSurvivor")
	case counts[running] > 0:
		return wait("CommandRunning")
	case cmd.Instruction != pause && proven && counts[failure] > 0:
		return block("CommandDiverged")
	case counts[unconfirmed] > 0 && !v.settled(&cmd, proven):
		return wait("CommandUnconfirmed")
	}
	if cmd.Instruction != pause {
		v.saved.Command = action.ID
	}
	if cmd.Instruction == scaleDown && proven {
		v.remove(cmd.Removed[0])
	}
	if cmd.Instruction != pause && counts[succeeded] == len(cmd.Recipients) {
		return v.ready(v.capacity())
	}
	return r.Decision{Kind: r.Commit, Reason: "CommandSettled", State: encode(v.saved)}
}

// settled covers recipients whose new fault replaced the command outcome. The
// recovery vote is collective, so one success proves the round finished.
func (v *view) settled(cmd *command, proven bool) bool {
	if cmd.Instruction == pause || !proven {
		return false
	}
	return !slices.ContainsFunc(cmd.Recipients, func(slot int32) bool {
		state := v.state(slot)
		return state == r.Unknown || state == r.Missing || state != r.Terminal && v.reports[slot].FTState != "" &&
			v.reports[slot].RequestID == v.saved.Command
	})
}

func (v *view) issued(cmd *command, action *api.Action) bool {
	for i, slot := range cmd.Recipients {
		known := slices.ContainsFunc(v.roster, func(m api.Member) bool { return m.Slot == slot })
		if !known || i > 0 && cmd.Recipients[i-1] >= slot || slot == action.Removing && action.Removing != 0 {
			return false
		}
	}
	switch cmd.Instruction {
	case scaleDown:
		return v.lost == nil && cmd.Removed[0] > 0 && cmd.Removed[0] == action.Removing &&
			len(cmd.Recipients) == len(v.roster)-1
	case retry:
		return action.Removing == 0 && len(cmd.Recipients) == len(v.roster)
	}
	return true
}

func (v *view) remove(slot int32) {
	v.saved.Removed = []int32{slot}
	v.roster = slices.DeleteFunc(slices.Clone(v.roster), func(m api.Member) bool {
		if m.Slot != slot {
			return false
		}
		v.lost = &m
		return true
	})
}
