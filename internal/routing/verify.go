// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package routing verifies Pod admission and the client path through a pinned picker.
package routing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
)

var ErrUnverified = errors.New("route confirmation missing or stale")

type Verifier struct {
	client  *http.Client
	port    string
	gateway string
	token   string
}

func New(gateway, token string, port int, timeout time.Duration,
	guard func(http.RoundTripper) http.RoundTripper,
) (*Verifier, error) {
	base, err := url.Parse(gateway)
	if err != nil || base.Hostname() == "" || base.Scheme != "http" && base.Scheme != "https" || base.User != nil ||
		base.RawQuery != "" || base.Fragment != "" || port <= 0 || port > 65535 || guard == nil || timeout <= 0 ||
		strings.ContainsAny(token, "\r\n") {
		return nil, ErrUnverified
	}
	transport := &http.Transport{DisableKeepAlives: true}
	return &Verifier{gateway: strings.TrimRight(gateway, "/"), token: token, port: strconv.Itoa(port), client: &http.Client{
		Timeout: timeout, Transport: guard(transport),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (v *Verifier) gate(ctx context.Context, ep *r.Endpoint, closed bool) (types.UID, error) {
	address := net.JoinHostPort(ep.IP, v.port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+gate.StatusPath, http.NoBody)
	if err != nil {
		return "", err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var report struct {
		Boot     types.UID `json:"bootID"`
		UID      types.UID `json:"podUID"`
		Route    *string   `json:"route"`
		InFlight *int      `json:"inFlight"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(raw) > 4096 || resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &report) != nil ||
		report.Boot == "" || report.UID != ep.Member.Pod.UID || report.Route == nil ||
		*report.Route != ep.Stamp || report.InFlight == nil ||
		*report.InFlight < 0 || closed && *report.InFlight != 0 {
		return "", ErrUnverified
	}
	return report.Boot, nil
}

// Closed brackets an engine drain check with acknowledgements from the same
// proxy processes. A proxy restart loses its in-flight counter.
func (v *Verifier) Closed(ctx context.Context, group *r.Replica, target *r.Target, id string, idle func() error) error {
	if id == "" || len(target.Endpoints) == 0 || idle == nil {
		return ErrUnverified
	}
	boots := make([]types.UID, len(target.Endpoints))
	for pass := range 2 {
		for index := range target.Endpoints {
			ep := &target.Endpoints[index]
			if int(ep.Member.Slot) != index || ep.Ports != "" {
				return ErrUnverified
			}
			if ep.Absent && ep.IP == "" && ep.Stamp == "" && missingAllowed(group, ep.Member.Slot) {
				continue
			}
			expected := gate.Stamp(group.UID, id, ep.Member.Pod.UID, false)
			fresh := ep.Stamp == "" && missingAllowed(group, ep.Member.Slot)
			if lost := group.State.Excluded; lost != nil && lost.Slot == ep.Member.Slot && group.State.Pending != nil &&
				group.State.Pending.Kind == r.Verify {
				// A withdrawn offer restamps admitted Pods. The excluded Pod keeps
				// its original closed token, which its gate must still acknowledge.
				fresh = fresh || gate.ClosedFor(ep.Stamp, group.UID, ep.Member.Pod.UID)
			}
			if ep.Absent || ep.IP == "" || ep.Member.Pod.UID == "" || !fresh && ep.Stamp != expected {
				return ErrUnverified
			}
			boot, err := v.gate(ctx, ep, true)
			if err != nil || pass > 0 && boots[index] != boot {
				return ErrUnverified
			}
			boots[index] = boot
		}
		if pass == 0 {
			if err := idle(); err != nil {
				return err
			}
		}
	}
	return nil
}

func missingAllowed(group *r.Replica, slot int32) bool {
	status := &group.State
	member := r.UnavailableMember(status)
	return member != nil && member.Slot == slot
}

func (v *Verifier) Opened(ctx context.Context, group *r.Replica, target *r.Target, id string) error {
	return v.check(ctx, group, target, id, false)
}

func (v *Verifier) Routed(ctx context.Context, group *r.Replica, target *r.Target, id string) error {
	return v.check(ctx, group, target, id, true)
}

// DrainStarted recognizes the first conditional patch. Route always
// closes the leader first. Unrelated routing changes cannot prove a close.
func (v *Verifier) DrainStarted(group *r.Replica, target *r.Target) bool {
	a := group.State.Pending
	if a == nil || a.Kind != r.Drain || !a.Issued || a.ID == "" || len(target.Endpoints) == 0 {
		return false
	}
	leader := &target.Endpoints[0]
	uid := group.State.LeaderPodUID
	return uid != "" && leader.Member.Pod.UID == uid && leader.Ports == "" &&
		leader.Stamp == gate.Stamp(group.UID, a.ID, uid, false)
}

// A new standby has no offer. An existing close must belong to this
// group and Pod, or the next drain cannot safely update it.
func excludedClosed(uid types.UID, ep *r.Endpoint) bool {
	return ep.Ports == "" && (ep.Stamp == "" || gate.ClosedFor(ep.Stamp, uid, ep.Member.Pod.UID))
}

// Published checks the current routing metadata between active probes.
func (v *Verifier) Published(group *r.Replica, target *r.Target) bool {
	status := &group.State
	if status.RouteID == "" || len(status.Admitted) == 0 || len(target.Endpoints) != int(group.State.Size) {
		return false
	}
	cursor := 0
	for index := range target.Endpoints {
		ep := &target.Endpoints[index]
		if status.Excluded != nil && int(status.Excluded.Slot) == index {
			if !excludedClosed(group.UID, ep) {
				return false
			}
			continue
		}
		if cursor >= len(status.Admitted) {
			return false
		}
		member := &status.Admitted[cursor]
		if old := r.UnavailableMember(status); old != nil && *old == *member && ep.Member.Pod.UID != old.Pod.UID &&
			ep.Stamp == "" && ep.Ports == "" {
			cursor++
			continue
		}
		if int(member.Slot) != index || member.Pod != ep.Member.Pod || ep.Ports != v.port ||
			ep.Stamp != gate.Stamp(group.UID, status.RouteID, member.Pod.UID, true) {
			return false
		}
		cursor++
	}
	return cursor == len(status.Admitted)
}

func (v *Verifier) check(ctx context.Context, group *r.Replica, target *r.Target, id string, public bool) error {
	admitted := group.State.Admitted
	if id == "" || len(admitted) == 0 || target.Model == "" || len(target.Endpoints) != int(group.State.Size) {
		return ErrUnverified
	}
	next := 0
	for index := range target.Endpoints {
		ep := &target.Endpoints[index]
		if int(ep.Member.Slot) != index {
			return ErrUnverified
		}
		if next == len(admitted) || int(admitted[next].Slot) != index {
			if !missingAllowed(group, ep.Member.Slot) || !excludedClosed(group.UID, ep) {
				return ErrUnverified
			}
			if ep.Absent && ep.IP == "" && ep.Stamp == "" {
				continue
			}
			if ep.IP == "" || ep.Absent || ep.Member.Pod.UID == "" {
				return ErrUnverified
			}
			if _, err := v.gate(ctx, ep, true); err != nil {
				return err
			}
			continue
		}
		member := admitted[next]
		next++
		if member.Pod != ep.Member.Pod || ep.IP == "" || ep.Absent || member.Pod.UID == "" ||
			ep.Ports != v.port && (public || ep.Ports != "") || ep.Stamp != gate.Stamp(group.UID, id, member.Pod.UID, true) {
			return ErrUnverified
		}
		if _, err := v.gate(ctx, ep, false); err != nil {
			return err
		}
		if public {
			if err := v.probe(ctx, ep, target.Model); err != nil {
				return err
			}
		}
	}
	if next != len(admitted) {
		return ErrUnverified
	}
	return nil
}

func (v *Verifier) probe(ctx context.Context, ep *r.Endpoint, model string) error {
	data, err := json.Marshal(map[string]any{
		"model": model, "prompt": "ping", "temperature": 0,
		"max_tokens": 8, "ignore_eos": true,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.gateway+"/v1/completions", bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("X-Llm-D-Pin-Host-Port", net.JoinHostPort(ep.IP, v.port))
	req.Header.Set("Content-Type", "application/json")
	if v.token != "" {
		req.Header.Set("Authorization", "Bearer "+v.token)
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get(gate.RouteHeader) != ep.Stamp ||
		resp.Header.Get(gate.UIDHeader) != string(ep.Member.Pod.UID) || !r.ValidCompletion(raw) {
		return ErrUnverified
	}
	return nil
}
