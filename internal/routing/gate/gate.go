// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package gate admits client requests using a Pod's projected routing token.
package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/pin"
)

const (
	ReadyPath       = "/iro/ready"
	StatusPath      = "/iro/routing"
	UIDHeader       = "X-Iro-Pod-Uid"
	RouteHeader     = "X-Iro-Route"
	AdmissionHeader = "X-Iro-Admission"
)

type ProbeConfig struct {
	RequirePrefill bool
	Key            string
	Address        string
	Template       string
	Revision       string
}

type Report struct {
	RequirePrefill bool      `json:"requirePrefill"`
	Template       string    `json:"template"`
	Revision       string    `json:"revision"`
	Boot           types.UID `json:"bootID"`
	UID            types.UID `json:"podUID"`
	Route          string    `json:"route"`
	InFlight       int       `json:"inFlight"`
	Admissions     uint64    `json:"admissions"`
}

type Gate struct {
	used       map[string]int64
	probes     ProbeConfig
	mu         sync.Mutex
	uid        types.UID
	path       string
	requests   int
	admissions uint64
	boot       types.UID
	last       string
	retired    map[string]bool
	next       http.Handler
	ready      func(context.Context) bool
}

func Stamp(uid types.UID, action string, pod types.UID, open bool) string {
	state := "closed"
	if open {
		state = "open"
	}
	return strings.Join([]string{state, string(uid), action, string(pod)}, "/")
}

func ProbeStamp(uid types.UID, action string, pod types.UID) string {
	return strings.Join([]string{"probe", string(uid), action, string(pod)}, "/")
}

func ClosedFor(token string, group, pod types.UID) bool {
	parts := strings.Split(token, "/")
	return group != "" && pod != "" && len(parts) == 4 && parts[2] != "" && token == Stamp(group, parts[2], pod, false)
}

func New(uid types.UID, path string, upstream *url.URL, token string, ready func(context.Context) bool,
	probes ProbeConfig,
) *Gate {
	proxy := &httputil.ReverseProxy{Rewrite: func(req *httputil.ProxyRequest) {
		req.SetURL(upstream)
		req.Out.Header.Del(AdmissionHeader)
		req.Out.Header.Del(RouteHeader)
		req.Out.Header.Del(UIDHeader)
		req.Out.Header.Del(pin.AddressHeader)
		req.Out.Header.Del(pin.Header)
		req.Out.Header.Del(pin.NonceHeader)
		req.Out.Header.Del("Authorization")
		if token != "" {
			req.Out.Header.Set("Authorization", "Bearer "+token)
		}
	}, ModifyResponse: func(resp *http.Response) error {
		resp.Header.Del(AdmissionHeader)
		resp.Header.Del(RouteHeader)
		resp.Header.Del(UIDHeader)
		resp.Header.Del(pin.NonceHeader)
		resp.Header.Del(pin.Header)
		return nil
	}}
	return &Gate{
		probes: probes, uid: uid, path: path, next: proxy, ready: ready, boot: uuid.NewUUID(),
		retired: map[string]bool{}, used: map[string]int64{},
	}
}

// Read the single Downward API item under the same lock used for admission.
// Once a close is acknowledged no handler can increment using the old token.
func (g *Gate) enter(inspect bool, proof *pin.Proof) (Report, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	data, err := os.ReadFile(g.path)
	token := string(data)
	report := Report{
		UID: g.uid, Route: token, InFlight: g.requests, Boot: g.boot, Admissions: g.admissions,
		Template: g.probes.Template, Revision: g.probes.Revision, RequirePrefill: g.probes.RequirePrefill,
	}
	if err != nil || g.retired[token] {
		report.Boot = ""
		return report, false
	}
	if g.last != token && (strings.HasPrefix(g.last, "open/") || strings.HasPrefix(g.last, "probe/")) {
		g.retired[g.last] = true
	}
	g.last = token
	parts := strings.Split(token, "/")
	if len(parts) != 4 || parts[1] == "" || parts[2] == "" || parts[3] != string(g.uid) ||
		g.uid == "" || strings.ContainsAny(token, "\r\n") {
		return report, false
	}
	if proof != nil {
		cutoff := time.Now().Unix() - 30
		if proof.Route != token || proof.UID != string(g.uid) || proof.Template != g.probes.Template ||
			proof.Revision != g.probes.Revision || proof.Address != g.probes.Address ||
			proof.Boot != string(g.boot) || proof.Issued < cutoff || g.used[proof.Nonce] != 0 {
			return report, false
		}
		maps.DeleteFunc(g.used, func(_ string, issued int64) bool { return issued < cutoff })
		g.used[proof.Nonce] = proof.Issued
	} else if parts[0] != "open" {
		return report, false
	}
	if !inspect {
		g.requests++
		g.admissions++
	}
	return report, true
}

// A proof admits only the fixed completion used by the verifier. Forward
// canonical JSON so duplicate keys cannot have a different upstream meaning.
func validProbe(req *http.Request, proof *pin.Proof) bool {
	raw, err := io.ReadAll(io.LimitReader(req.Body, 4097))
	if err != nil || len(raw) > 4096 {
		return false
	}
	var fields map[string]any
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	expected, err := pin.Payload(proof.Model)
	body, marshalErr := json.Marshal(fields)
	if err != nil || marshalErr != nil || !bytes.Equal(body, expected) {
		return false
	}
	req.Body = io.NopCloser(bytes.NewReader(expected))
	req.ContentLength = int64(len(expected))
	return true
}

func (g *Gate) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	if req.Method == http.MethodGet && path == ReadyPath {
		w.Header().Set("Cache-Control", "no-store")
		before, open := g.enter(true, nil)
		if open && g.ready != nil && g.ready(req.Context()) {
			if after, stillOpen := g.enter(true, nil); stillOpen && after.Route == before.Route {
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if req.Method == http.MethodGet && path == StatusPath {
		report, _ := g.enter(true, nil)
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
	if requested := req.Header.Get(pin.RevisionHeader); requested != "" && requested != g.probes.Revision {
		http.Error(w, "wrong revision", http.StatusServiceUnavailable)
		return
	}
	var proof *pin.Proof
	if values := req.Header.Values(pin.Header); len(values) > 0 {
		var valid bool
		proof, valid = pin.Verify(g.probes.Key, values[0], time.Now())
		if !valid || len(values) != 1 || path != "/v1/completions" || proof.Revision != req.Header.Get(pin.RevisionHeader) ||
			g.probes.RequirePrefill && req.Header.Get("X-Llm-D-Prefiller-Host-Port") == "" || !validProbe(req, proof) {
			http.Error(w, "invalid probe", http.StatusForbidden)
			return
		}
	}
	report, ok := g.enter(false, proof)
	if !ok {
		if proof == nil {
			w.Header().Set(AdmissionHeader, "rejected")
			w.Header().Set("Cache-Control", "no-store")
		}
		http.Error(w, "not accepting traffic", http.StatusServiceUnavailable)
		return
	}
	defer func() { g.mu.Lock(); g.requests--; g.mu.Unlock() }()
	if proof != nil {
		w.Header().Set(pin.NonceHeader, proof.Nonce)
	}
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
