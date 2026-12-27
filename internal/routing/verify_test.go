// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package routing_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/pin"
)

type trip func(*http.Request) (string, http.Header)

func (call trip) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	body, headers := call(req)
	return &http.Response{StatusCode: http.StatusOK, Header: headers, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func verifier(t *testing.T, server trip) *routing.Verifier {
	t.Helper()
	v, err := routing.New("http://gateway", "router-only", 8200, time.Second,
		func(http.RoundTripper) http.RoundTripper { return server })
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func fixture() (*r.Replica, *r.Target) {
	member := api.Member{Slot: 0, Pod: api.Ref{UID: "leader", Name: "leader"}}
	lost := api.Member{Slot: 1, Pod: api.Ref{UID: "old", Name: "old"}}
	group := &r.Replica{
		EngineGroup: &api.EngineGroup{
			ObjectMeta: metav1.ObjectMeta{UID: "group"},
		},
		State: api.ReplicaStatus{
			ReplicaBinding: api.ReplicaBinding{Size: 2, Revision: "t2"}, Admitted: []api.Member{member}, Excluded: &lost,
		},
	}
	target := &r.Target{Model: "m", Endpoints: []r.Endpoint{
		{Member: member, IP: "192.0.2.1", Stamp: gate.Stamp("group", "close", "leader", false)},
		{Member: api.Member{Slot: 1}, Absent: true},
	}}
	return group, target
}

func TestDrainRequiresSameProcessAndProvenAbsence(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{
		"clean", "restart", "in-flight", "stale", "open", "missing", "invalid", "malformed", "intervening", "no-counter",
	} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			group, target := fixture()
			boot := "one"
			stamp := target.Endpoints[0].Stamp
			active := 0
			admissions := 2
			switch tc {
			case "in-flight":
				active = 1
			case "stale":
				stamp = "old"
			case "open":
				target.Endpoints[1].Stamp = "open/x"
			case "missing":
				target.Endpoints[1].Absent = false
			case "invalid":
				target.Endpoints[1].Ports = "8200"
			}
			server := verifier(t, func(req *http.Request) (string, http.Header) {
				if req.Header.Get("Authorization") != "" {
					t.Error("gateway token reached pod")
				}
				if tc == "malformed" {
					return "{}", http.Header{}
				}
				if tc == "no-counter" {
					return fmt.Sprintf(`{"bootID":%q,"podUID":"leader","route":%q,"inFlight":%d}`, boot, stamp, active), http.Header{}
				}
				return fmt.Sprintf(`{"bootID":%q,"podUID":"leader","route":%q,"inFlight":%d,"admissions":%d}`,
					boot, stamp, active, admissions), http.Header{}
			})
			err := server.Closed(t.Context(), group, target, "close", func() error {
				if tc == "restart" {
					boot = "two"
				}
				if tc == "intervening" {
					admissions++
				}
				return nil
			})
			if (err == nil) != (tc == "clean") {
				t.Fatal(err)
			}
		})
	}
}

func TestRoutedRequiresPinnedDecode(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"verified", "wrong-pod", "old-stamp", "stale-nonce", "unadvertised", "extra", "short"} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			group, target := fixture()
			ep := &target.Endpoints[0]
			ep.Stamp = gate.Stamp("group", "open", "leader", true)
			ep.Ports = "8200"
			if tc == "unadvertised" {
				ep.Ports = ""
			}
			if tc == "extra" {
				target.Endpoints[1].Ports = "8200"
			}
			server := verifier(t, func(req *http.Request) (string, http.Header) {
				if req.URL.Path == gate.StatusPath {
					return fmt.Sprintf(`{"bootID":"one","podUID":"leader","route":%q,"inFlight":3,`+
						`"template":"t2","revision":"r2"}`, ep.Stamp), http.Header{}
				}
				if req.Header.Get("Authorization") != "Bearer router-only" || req.Header.Get("X-Llm-D-Pin-Host-Port") != "192.0.2.1:8200" ||
					req.URL.Host != "gateway" || req.URL.Path != "/v1/completions" {
					t.Error("wrong verification path")
				}
				headers := http.Header{}
				proof, ok := pin.Verify("router-only", req.Header.Get(pin.Header), time.Now())
				if !ok || proof.Template != "t2" || proof.Revision != "r2" || proof.Candidate() {
					t.Error("missing public route proof")
					return "", headers
				}
				headers.Set(pin.NonceHeader, proof.Nonce)
				headers.Set(gate.UIDHeader, "leader")
				headers.Set(gate.RouteHeader, ep.Stamp)
				tokens := 8
				switch tc {
				case "wrong-pod":
					headers.Set(gate.UIDHeader, "other")
				case "old-stamp":
					headers.Set(gate.RouteHeader, "stale")
				case "stale-nonce":
					headers.Set(pin.NonceHeader, "old")
				case "short":
					tokens = 1
				}
				return fmt.Sprintf(`{"usage":{"completion_tokens":%d},"choices":[{"finish_reason":"length"}]}`, tokens), headers
			})
			if err := server.Routed(t.Context(), group, target, "open"); (err == nil) != (tc == "verified") {
				t.Fatal(err)
			}
		})
	}
}

func TestBoundedCandidatePins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group, target := fixture()
		const size = 17
		group.State.Size, group.State.Excluded, group.State.Admitted = size, nil, nil
		target.Endpoints = make([]r.Endpoint, size)
		lookup := map[string]*r.Endpoint{}
		for i := range int32(size) {
			name := fmt.Sprintf("pod-%d", i)
			m := api.Member{Slot: i, Pod: api.Ref{UID: types.UID(name), Name: name}}
			group.State.Admitted = append(group.State.Admitted, m)
			ep := &target.Endpoints[i]
			ep.Member, ep.IP, ep.Stamp = m, fmt.Sprintf("192.0.2.%d", i+1), gate.ProbeStamp(group.UID, "offer", m.Pod.UID)
			lookup[ep.IP] = ep
		}
		var active, calls atomic.Int32
		badRevision := false
		server := verifier(t, func(req *http.Request) (string, http.Header) {
			if req.URL.Path == gate.StatusPath {
				ep := lookup[req.URL.Hostname()]
				revision := "blue"
				if badRevision && ep.Member.Slot == size-1 {
					revision = "green"
				}
				return fmt.Sprintf(`{"bootID":"one","podUID":%q,"route":%q,"inFlight":0,"admissions":0,"template":"t2","revision":%q}`,
					ep.Member.Pod.UID, ep.Stamp, revision), http.Header{}
			}
			proof, ok := pin.Verify("router-only", req.Header.Get(pin.Header), time.Now())
			if !ok || !proof.Candidate() || proof.Revision != "blue" || req.Header.Get(pin.RevisionHeader) != "blue" {
				t.Error("unbound proof")
				return "", http.Header{}
			}
			calls.Add(1)
			if active.Add(1) > 8 {
				t.Error("too many concurrent pins")
			}
			defer active.Add(-1)
			time.Sleep(100 * time.Millisecond)
			header := http.Header{}
			header.Set(gate.UIDHeader, proof.UID)
			header.Set(gate.RouteHeader, proof.Route)
			header.Set(pin.NonceHeader, proof.Nonce)
			return `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`, header
		})
		start := time.Now()
		if err := server.Candidate(t.Context(), group, target, "offer"); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != size || time.Since(start) != 300*time.Millisecond {
			t.Fatalf("%d pins in %v", calls.Load(), time.Since(start))
		}
		badRevision = true
		if err := server.Candidate(t.Context(), group, target, "offer"); err == nil || calls.Load() != size {
			t.Fatal("sent a pin across mixed gate revisions")
		}
	})
}

func TestDecodeOnlyCandidateAndGateOnlyWithdrawal(t *testing.T) {
	t.Parallel()
	group, target := fixture()
	group.Spec.LWS = api.Ref{Name: "decode", UID: "lws"}
	group.Spec.Set = group.Spec.LWS
	ep := &target.Endpoints[0]
	ep.Member.Address = ep.IP
	group.State.Admitted[0].Address = ep.IP
	ep.Stamp = gate.ProbeStamp(group.UID, "offer", ep.Member.Pod.UID)
	wire := trip(func(req *http.Request) (string, http.Header) {
		if req.URL.Host != "192.0.2.1:8200" || req.Header.Get("Authorization") != "" {
			t.Error("standalone private probe leaked gateway credentials or used public readiness")
		}
		if req.URL.Path == gate.StatusPath {
			return fmt.Sprintf(`{"bootID":"one","podUID":"leader","route":%q,"inFlight":0,"admissions":0,`+
				`"template":"t2","revision":"t2"}`, ep.Stamp), http.Header{}
		}
		p, ok := pin.Verify("router-only", req.Header.Get(pin.Header), time.Now())
		if !ok || !p.Candidate() || p.Boot != "one" {
			t.Error("invalid private probe")
			return "", nil
		}
		h := http.Header{}
		h.Set(pin.NonceHeader, p.Nonce)
		h.Set(gate.UIDHeader, p.UID)
		h.Set(gate.RouteHeader, p.Route)
		return `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`, h
	})
	if err := verifier(t, wire).Candidate(t.Context(), group, target, "offer"); err != nil {
		t.Fatal(err)
	}
	reader, err := routing.NewGateReader(8200, time.Second, func(http.RoundTripper) http.RoundTripper { return wire })
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Candidate(t.Context(), group, target, "offer"); err == nil {
		t.Fatal("gate reader enabled promotion")
	}
	group.State.Pending = &api.Action{Kind: r.Withdraw, ID: "withdraw", OfferID: "offer"}
	if err := reader.Withdrawn(t.Context(), group); err == nil {
		t.Fatal("accepted the stale projection")
	}
	ep.Stamp = gate.Stamp(group.UID, "withdraw", ep.Member.Pod.UID, false)
	if err := reader.Withdrawn(t.Context(), group); err != nil {
		t.Fatal(err)
	}
}
