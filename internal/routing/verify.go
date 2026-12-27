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
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/pin"
)

var ErrUnverified = errors.New("route confirmation missing or stale")

type Verifier struct {
	client  *http.Client
	port    string
	gateway string
	token   string
	pins    chan struct{}
}

// NewGateReader keeps compensating closes verifiable with live recovery disabled.
func NewGateReader(port int, timeout time.Duration, guard func(http.RoundTripper) http.RoundTripper) (*Verifier, error) {
	if port <= 0 || port > 65535 || guard == nil || timeout <= 0 {
		return nil, ErrUnverified
	}
	transport := &http.Transport{DisableKeepAlives: true}
	return &Verifier{port: strconv.Itoa(port), client: &http.Client{
		Timeout: timeout, Transport: guard(transport),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func New(gateway, token string, port int, timeout time.Duration,
	guard func(http.RoundTripper) http.RoundTripper,
) (*Verifier, error) {
	base, err := url.Parse(gateway)
	if err != nil || base.Hostname() == "" || base.Scheme != "http" && base.Scheme != "https" || base.User != nil ||
		base.RawQuery != "" || base.Fragment != "" || strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return nil, ErrUnverified
	}
	v, err := NewGateReader(port, timeout, guard)
	if err != nil {
		return nil, err
	}
	v.gateway, v.token, v.pins = strings.TrimRight(gateway, "/"), token, make(chan struct{}, 8)
	return v, nil
}

func parallel(ctx context.Context, n int, run func(int) error) error {
	errs := make([]error, n+1)
	workqueue.ParallelizeUntil(ctx, 8, n, func(index int) { errs[index] = run(index) })
	errs[n] = ctx.Err()
	return errors.Join(errs...)
}

func (v *Verifier) gate(ctx context.Context, ep *r.Endpoint, idle bool) (*gate.Report, error) {
	ip, err := netip.ParseAddr(ep.IP)
	if err != nil || !ip.IsGlobalUnicast() || ep.Member.Pod.UID == "" {
		return nil, ErrUnverified
	}
	address := net.JoinHostPort(ep.IP, v.port)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+address+gate.StatusPath, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var report struct {
		RequirePrefill bool      `json:"requirePrefill"`
		Boot           types.UID `json:"bootID"`
		UID            types.UID `json:"podUID"`
		Route          *string   `json:"route"`
		InFlight       *int      `json:"inFlight"`
		Admissions     *uint64   `json:"admissions"`
		Template       string    `json:"template"`
		Revision       string    `json:"revision"`
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(raw) > 4096 || resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &report) != nil ||
		report.Boot == "" || report.UID != ep.Member.Pod.UID || report.Route == nil ||
		*report.Route != ep.Stamp || report.InFlight == nil ||
		*report.InFlight < 0 || idle && (*report.InFlight != 0 || report.Admissions == nil) {
		return nil, ErrUnverified
	}
	return &gate.Report{
		Boot: report.Boot, UID: report.UID, Route: *report.Route, InFlight: *report.InFlight,
		Admissions: ptr.Deref(report.Admissions, 0),
		Template:   report.Template, Revision: report.Revision, RequirePrefill: report.RequirePrefill,
	}, nil
}

// Withdrawn requires a local admission decision from every original gate.
// In-flight requests are checked separately by Closed before any resize.
func (v *Verifier) Withdrawn(ctx context.Context, group *r.Replica) error {
	st := &group.State
	if v == nil || group.UID == "" || st.Pending == nil || st.Pending.Kind != r.Withdraw ||
		st.Pending.ID == "" || len(st.Admitted) == 0 {
		return ErrUnverified
	}
	return parallel(ctx, len(st.Admitted), func(index int) error {
		member := st.Admitted[index]
		ep := &r.Endpoint{IP: member.Address, Member: member, Stamp: gate.Stamp(group.UID, st.Pending.ID, member.Pod.UID, false)}
		_, err := v.gate(ctx, ep, false)
		return err
	})
}

// Closed brackets an engine drain check with acknowledgements from the same
// proxy processes. A request can start and finish between two idle reads.
func (v *Verifier) Closed(ctx context.Context, group *r.Replica, target *r.Target, id string, idle func() error) error {
	if id == "" || len(target.Endpoints) == 0 || idle == nil {
		return ErrUnverified
	}
	type barrier struct {
		boot       types.UID
		admissions uint64
	}
	before := make([]barrier, len(target.Endpoints))
	for pass := range 2 {
		err := parallel(ctx, len(target.Endpoints), func(index int) error {
			ep := &target.Endpoints[index]
			if int(ep.Member.Slot) != index || ep.Ports != "" {
				return ErrUnverified
			}
			if ep.Absent && ep.IP == "" && ep.Stamp == "" && missingAllowed(group, ep.Member.Slot) {
				return nil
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
			report, err := v.gate(ctx, ep, true)
			if err != nil {
				return ErrUnverified
			}
			current := barrier{boot: report.Boot, admissions: report.Admissions}
			if pass > 0 && before[index] != current {
				return ErrUnverified
			}
			before[index] = current
			return nil
		})
		if err != nil {
			return err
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

type checkMode int

const (
	candidate checkMode = iota
	opened
	public
)

func (v *Verifier) Candidate(ctx context.Context, group *r.Replica, target *r.Target, id string) error {
	return v.check(ctx, group, target, id, candidate)
}

func (v *Verifier) Opened(ctx context.Context, group *r.Replica, target *r.Target, id string) error {
	return v.check(ctx, group, target, id, opened)
}

func (v *Verifier) Routed(ctx context.Context, group *r.Replica, target *r.Target, id string) error {
	return v.check(ctx, group, target, id, public)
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

func (v *Verifier) check(ctx context.Context, group *r.Replica, target *r.Target, id string, mode checkMode) error {
	admitted := group.State.Admitted
	if v == nil || v.token == "" || group.UID == "" || id == "" || len(admitted) == 0 || target.Model == "" ||
		group.State.Revision == "" || len(target.Endpoints) != int(group.State.Size) {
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
			continue
		}
		member := admitted[next]
		next++
		member.Instance, member.LauncherID = "", ""
		if member != ep.Member || ep.IP == "" || ep.Absent || member.Pod.UID == "" {
			return ErrUnverified
		}
		if mode == candidate {
			if ep.Ports != "" || ep.Stamp != gate.ProbeStamp(group.UID, id, member.Pod.UID) {
				return ErrUnverified
			}
			continue
		}
		if ep.Ports != v.port && (mode == public || ep.Ports != "") || ep.Stamp != gate.Stamp(group.UID, id, member.Pod.UID, true) {
			return ErrUnverified
		}
	}
	if next != len(admitted) {
		return ErrUnverified
	}
	reports := make([]*gate.Report, len(target.Endpoints))
	err := parallel(ctx, len(target.Endpoints), func(index int) error {
		ep := &target.Endpoints[index]
		if ep.Absent {
			return nil
		}
		excluded := group.State.Excluded != nil && ep.Member.Slot == group.State.Excluded.Slot
		report, err := v.gate(ctx, ep, excluded || mode == candidate)
		if err != nil {
			return r.ErrGatePending
		}
		reports[index] = report
		return nil
	})
	if err != nil {
		return err
	}
	for _, member := range admitted {
		report := reports[member.Slot]
		if report == nil || reports[0] == nil || report.Template != group.State.Revision ||
			report.Revision == "" || report.Revision != reports[0].Revision || report.RequirePrefill != reports[0].RequirePrefill {
			return ErrUnverified
		}
	}
	if mode == opened {
		return nil
	}
	// A standalone, decode-only pool can have no ready endpoints at all.
	// Its private selection goes directly to the gate without gateway credentials.
	direct := mode == candidate && group.Spec.LWS.UID != "" && group.Spec.Set == group.Spec.LWS && !reports[0].RequirePrefill
	return parallel(ctx, len(admitted), func(index int) error {
		ep := &target.Endpoints[admitted[index].Slot]
		return v.probe(ctx, ep, target.Model, reports[ep.Member.Slot], direct)
	})
}

func (v *Verifier) probe(ctx context.Context, ep *r.Endpoint, model string, report *gate.Report, direct bool) error {
	select {
	case v.pins <- struct{}{}:
		defer func() { <-v.pins }()
	case <-ctx.Done():
		return ctx.Err()
	}
	data, err := pin.Payload(model)
	if err != nil {
		return err
	}
	base := v.gateway
	if direct {
		base = "http://" + net.JoinHostPort(ep.IP, v.port)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/completions", bytes.NewReader(data))
	if err != nil {
		return err
	}
	proof := pin.Proof{
		Address: net.JoinHostPort(ep.IP, v.port), UID: string(ep.Member.Pod.UID), Route: ep.Stamp,
		Model: model, Template: report.Template, Revision: report.Revision, Boot: string(report.Boot),
		Issued: time.Now().Unix(), Nonce: string(uuid.NewUUID()),
	}
	req.Header.Set(pin.AddressHeader, proof.Address)
	req.Header.Set(pin.Header, proof.Sign(v.token))
	req.Header.Set(pin.RevisionHeader, proof.Revision)
	req.Header.Set("Content-Type", "application/json")
	if !direct {
		req.Header.Set("Authorization", "Bearer "+v.token)
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get(gate.RouteHeader) != ep.Stamp ||
		resp.Header.Get(gate.UIDHeader) != proof.UID || resp.Header.Get(pin.NonceHeader) != proof.Nonce || !r.ValidCompletion(raw) {
		return ErrUnverified
	}
	return nil
}
