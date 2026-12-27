// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Command iro-gate serves the client-facing port of one engine Pod.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
)

func main() {
	port := flag.Int("port", 8200, "Public inference port")
	upstream := flag.Int("engine-port", 8000, "Local inference server port")
	path := flag.String("route-file", "/etc/iro/route", "Downward API route token")
	keyPath := flag.String("engine-key-file", "", "Use this private key for local engine calls")
	probePath := flag.String("probe-key-file", "", "Key for authenticated decode probes")
	requirePrefill := flag.Bool("require-prefill", false, "Require a compatible prefill selection for probes")
	flag.Parse()
	token := ""
	if *keyPath != "" {
		data, err := os.ReadFile(*keyPath)
		if err != nil {
			log.Fatal(err)
		}
		token = strings.TrimSpace(string(data))
		if token == "" || strings.ContainsAny(token, "\r\n") {
			log.Fatal("invalid engine key")
		}
	}
	key, err := os.ReadFile(*probePath)
	probes := gate.ProbeConfig{
		RequirePrefill: *requirePrefill || os.Getenv("DISAGGREGATED_SET") != "",
		Key:            strings.TrimSpace(string(key)),
		Address:        net.JoinHostPort(os.Getenv("POD_IP"), strconv.Itoa(*port)),
		Template:       os.Getenv("LWS_TEMPLATE_REVISION"), Revision: os.Getenv("ROUTING_REVISION"),
	}
	if probes.Revision == "" && !probes.RequirePrefill {
		probes.Revision = probes.Template
	}
	if err != nil || probes.Key == "" || probes.Key == token || strings.ContainsAny(probes.Key, "\r\n") ||
		os.Getenv("POD_IP") == "" || probes.Template == "" || probes.Revision == "" {
		log.Fatal("missing or invalid probe key, Pod address or revision")
	}
	uid := types.UID(os.Getenv("POD_UID"))
	if uid == "" || *port < 1 || *port > 65535 || *upstream < 1 || *upstream > 65535 || *port == *upstream {
		log.Fatal("invalid Pod UID or ports")
	}
	slot, err := strconv.Atoi(os.Getenv("LWS_WORKER_INDEX"))
	if err != nil || slot < 0 || slot > 255 {
		log.Fatal("invalid LWS_WORKER_INDEX")
	}
	ready := vllm.LocalReadiness(slot, *upstream, token)
	address := &url.URL{Scheme: "http", Host: fmt.Sprintf("127.0.0.1:%d", *upstream)}
	server := http.Server{
		Addr: fmt.Sprintf(":%d", *port), Handler: gate.New(uid, *path, address, token, ready, probes),
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute,
	}
	log.Fatal(server.ListenAndServe())
}
