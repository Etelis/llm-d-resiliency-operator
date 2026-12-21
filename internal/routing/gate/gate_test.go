// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package gate_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
)

func TestCloseWithActiveRequests(t *testing.T) {
	t.Parallel()
	entered, resume := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-resume
		w.Header().Set(gate.UIDHeader, "upstream")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	upstream, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "token")
	proxy := gate.New("pod", path, upstream, "", nil)
	set := func(value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	request := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, httptest.NewRequest(method, path, http.NoBody))
		return w
	}
	probe := func() gate.Report {
		t.Helper()
		var report gate.Report
		if err := json.Unmarshal(request("GET", gate.StatusPath).Body.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		return report
	}
	for _, token := range []string{"", "open", "open/a/b/other", "closed/group/id/pod"} {
		set(token)
		if got := request("POST", "/v1/completions").Code; got != 503 {
			t.Fatalf("%q HTTP %d", token, got)
		}
	}
	open, closed := gate.Stamp("group", "one", "pod", true), gate.Stamp("group", "two", "pod", false)
	set(open)
	if got := request("POST", "/v1/fault_tolerance/apply").Code; got != 404 {
		t.Fatal("exposed engine controls")
	}
	result := make(chan *httptest.ResponseRecorder, 1)
	go func() { result <- request("POST", "/v1/completions") }()
	<-entered
	set(closed)
	if got := request("POST", "/v1/completions").Code; got != 503 {
		t.Error("accepted after close")
	}
	if report := probe(); report.InFlight != 1 || report.Route != closed || report.UID != "pod" {
		t.Errorf("false drain: %+v", report)
	}
	close(resume)
	w := <-result
	if w.Code != 200 || w.Header().Get(gate.RouteHeader) != open || w.Header().Get(gate.UIDHeader) != "pod" {
		t.Error("missing identity")
	}
	if report := probe(); report.InFlight != 0 || report.Route != closed {
		t.Fatal("missing drain proof")
	}
}

func TestSupersededStampAndPrivateUpstream(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "Bearer private" || req.Header.Get("X-Llm-D-Pin-Host-Port") != "" {
			t.Error("forwarded untrusted authorization or routing hint")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	upstream, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "token")
	proxy := gate.New("pod", path, upstream, "private", nil)
	check := func(token, method, endpoint string, want int) {
		t.Helper()
		if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(method, endpoint, http.NoBody)
		req.Header.Set("Authorization", "Bearer external")
		req.Header.Set("X-Llm-D-Pin-Host-Port", "other")
		response := httptest.NewRecorder()
		proxy.ServeHTTP(response, req)
		if response.Code != want {
			t.Errorf("%s %s got %d", token, endpoint, response.Code)
		}
	}
	old := gate.Stamp("group", "one", "pod", true)
	check("", http.MethodGet, "/health", 200)
	check(old, http.MethodPost, "/v1/completions", 200)
	check(gate.Stamp("group", "two", "pod", false), http.MethodGet, gate.StatusPath, 200)
	check(old, http.MethodPost, "/v1/completions", 503)
	check(gate.Stamp("group", "three", "pod", true), http.MethodPost, "/v1/completions", 200)
}

func TestReadinessRequiresOpenRouteAndLocalRead(t *testing.T) {
	t.Parallel()
	token := filepath.Join(t.TempDir(), "route")
	set := func(stamp string) {
		t.Helper()
		if err := os.WriteFile(token, []byte(stamp), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	open := gate.Stamp("group", "offer", "pod", true)
	closed := gate.Stamp("group", "withdraw", "pod", false)
	healthy, revoke, calls := false, false, 0
	proxy := gate.New("pod", token, &url.URL{}, "", func(context.Context) bool {
		calls++
		if revoke {
			set(closed)
		}
		return healthy
	})
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/iro/ready", http.NoBody))
		if w.Code != want {
			t.Fatalf("readiness HTTP %d, want %d", w.Code, want)
		}
	}
	check(503)

	set(closed)
	check(503)
	if calls != 0 {
		t.Fatal("probe touched closed engine")
	}
	set(open)
	check(503)
	healthy = true
	check(200)
	revoke = true
	check(503)
	set(open)
	check(503)
}
