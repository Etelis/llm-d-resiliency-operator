// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package routing_test

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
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
		State: api.ReplicaStatus{ReplicaBinding: api.ReplicaBinding{Size: 2}, Admitted: []api.Member{member}, Excluded: &lost},
	}
	target := &r.Target{Model: "m", Endpoints: []r.Endpoint{
		{Member: member, IP: "192.0.2.1", Stamp: gate.Stamp("group", "close", "leader", false)},
		{Member: api.Member{Slot: 1}, Absent: true},
	}}
	return group, target
}

func TestDrainRequiresSameProcessAndProvenAbsence(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{"clean", "restart", "in-flight", "stale", "open", "missing", "invalid", "malformed"} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			group, target := fixture()
			boot := "one"
			stamp := target.Endpoints[0].Stamp
			active := 0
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
				return fmt.Sprintf(`{"bootID":%q,"podUID":"leader","route":%q,"inFlight":%d}`, boot, stamp, active), http.Header{}
			})
			err := server.Closed(t.Context(), group, target, "close", func() error {
				if tc == "restart" {
					boot = "two"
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
	for _, tc := range []string{"verified", "wrong-pod", "old-stamp", "unadvertised", "extra", "short"} {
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
					return fmt.Sprintf(`{"bootID":"one","podUID":"leader","route":%q,"inFlight":3}`, ep.Stamp), http.Header{}
				}
				if req.Header.Get("Authorization") != "Bearer router-only" || req.Header.Get("X-Llm-D-Pin-Host-Port") != "192.0.2.1:8200" ||
					req.URL.Host != "gateway" || req.URL.Path != "/v1/completions" {
					t.Error("wrong verification path")
				}
				headers := http.Header{}
				headers.Set(gate.UIDHeader, "leader")
				headers.Set(gate.RouteHeader, ep.Stamp)
				tokens := 8
				switch tc {
				case "wrong-pod":
					headers.Set(gate.UIDHeader, "other")
				case "old-stamp":
					headers.Set(gate.RouteHeader, "stale")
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
