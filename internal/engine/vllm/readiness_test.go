// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm_test

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
)

func TestLocalReadiness(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, status, command, id string
		rank, health              int
		ready                     bool
	}{
		{"initial", "healthy", "", "", 1, 200, true},
		{"restored", "healthy", "completed", "resize", 1, 200, true},
		{"dead", "dead", "", "", 1, 200, false},
		{"paused", "unhealthy", "", "", 1, 200, false},
		{"unconfirmed", "healthy", "completed", "", 1, 200, false},
		{"unknown", "healthy", "", "resize", 1, 200, false},
		{"recovering", "healthy", "recovering", "resize", 1, 200, false},
		{"failed", "healthy", "failed", "resize", 1, 200, false},
		{"foreign", "healthy", "", "", 0, 200, false},
		{"unavailable", "healthy", "", "", 1, 503, false},
		{"redirect", "healthy", "", "", 1, 302, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Header.Get("Authorization") != "Bearer test-only" || req.Method != http.MethodGet {
					t.Error("unexpected probe")
				}
				switch req.URL.Path {
				case "/health":
					w.Header().Set("Location", "/unexpected")
					w.WriteHeader(tc.health)
				case "/v1/fault_tolerance/status":
					_, _ = fmt.Fprintf(w, `{"schema_version":1,"engines":[{"id":%d,"status":%q,"ft_state":%q,"last_ft_request_id":%q}]}`,
						tc.rank, tc.status, tc.command, tc.id)
				default:
					t.Error("probe followed redirect")
				}
			}))
			defer s.Close()
			addr, ok := s.Listener.Addr().(*net.TCPAddr)
			if !ok {
				t.Fatal("expected a local TCP listener")
			}
			port := addr.Port
			probe := vllm.LocalReadiness(1, port, "test-only")
			if probe(t.Context()) != tc.ready {
				t.Fatal("wrong readiness")
			}
		})
	}
}
