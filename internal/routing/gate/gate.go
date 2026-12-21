// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package gate admits client requests using a Pod's projected routing token.
package gate

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
)

const (
	ReadyPath   = "/iro/ready"
	StatusPath  = "/iro/routing"
	UIDHeader   = "X-Iro-Pod-Uid"
	RouteHeader = "X-Iro-Route"
)

type Report struct {
	Boot     types.UID `json:"bootID"`
	UID      types.UID `json:"podUID"`
	Route    string    `json:"route"`
	InFlight int       `json:"inFlight"`
}

type Gate struct {
	mu       sync.Mutex
	uid      types.UID
	path     string
	requests int
	boot     types.UID
	last     string
	retired  map[string]bool
	next     http.Handler
	ready    func(context.Context) bool
}

func Stamp(uid types.UID, action string, pod types.UID, open bool) string {
	state := "closed"
	if open {
		state = "open"
	}
	return strings.Join([]string{state, string(uid), action, string(pod)}, "/")
}

func ClosedFor(token string, group, pod types.UID) bool {
	parts := strings.Split(token, "/")
	return group != "" && pod != "" && len(parts) == 4 && parts[2] != "" && token == Stamp(group, parts[2], pod, false)
}

func New(uid types.UID, path string, upstream *url.URL, token string, ready func(context.Context) bool) *Gate {
	proxy := &httputil.ReverseProxy{Rewrite: func(req *httputil.ProxyRequest) {
		req.SetURL(upstream)
		req.Out.Header.Del(RouteHeader)
		req.Out.Header.Del(UIDHeader)
		req.Out.Header.Del("X-Llm-D-Pin-Host-Port")
		if token != "" {
			req.Out.Header.Set("Authorization", "Bearer "+token)
		}
	}, ModifyResponse: func(resp *http.Response) error {
		resp.Header.Del(RouteHeader)
		resp.Header.Del(UIDHeader)
		return nil
	}}
	return &Gate{uid: uid, path: path, next: proxy, ready: ready, boot: uuid.NewUUID(), retired: map[string]bool{}}
}

// Read the single Downward API item under the same lock used for admission.
// Once a close is acknowledged no handler can increment using the old token.
func (g *Gate) enter(probe bool) (Report, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	data, err := os.ReadFile(g.path)
	token := string(data)
	report := Report{UID: g.uid, Route: token, InFlight: g.requests, Boot: g.boot}
	if err != nil || g.retired[token] {
		report.Boot = ""
		return report, false
	}
	if g.last != token && strings.HasPrefix(g.last, "open/") {
		g.retired[g.last] = true
	}
	g.last = token
	parts := strings.Split(token, "/")
	if len(parts) != 4 || parts[0] != "open" || parts[1] == "" || parts[2] == "" || parts[3] != string(g.uid) ||
		g.uid == "" || strings.ContainsAny(token, "\r\n") {
		return report, false
	}
	if !probe {
		g.requests++
	}
	return report, true
}

func (g *Gate) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	if req.Method == http.MethodGet && path == ReadyPath {
		w.Header().Set("Cache-Control", "no-store")
		before, open := g.enter(true)
		if open && g.ready != nil && g.ready(req.Context()) {
			if after, stillOpen := g.enter(true); stillOpen && after.Route == before.Route {
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if req.Method == http.MethodGet && path == StatusPath {
		report, _ := g.enter(true)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if err := json.NewEncoder(w).Encode(report); err != nil {
			return
		}
		return
	}
	if req.Method == http.MethodGet && (path == "/metrics" || path == "/health") {
		g.next.ServeHTTP(w, req)
		return
	}
	if !public(req) {
		http.Error(w, "unknown route", http.StatusNotFound)
		return
	}
	report, ok := g.enter(false)
	if !ok {
		http.Error(w, "not accepting traffic", http.StatusServiceUnavailable)
		return
	}
	defer func() { g.mu.Lock(); g.requests--; g.mu.Unlock() }()
	w.Header().Set(UIDHeader, string(g.uid))
	w.Header().Set(RouteHeader, report.Route)
	g.next.ServeHTTP(w, req)
}

func public(req *http.Request) bool {
	switch req.URL.Path {
	case "/v1/completions", "/v1/chat/completions", "/v1/responses":
		return req.Method == http.MethodPost
	case "/v1/models":
		return req.Method == http.MethodGet
	default:
		return false
	}
}
