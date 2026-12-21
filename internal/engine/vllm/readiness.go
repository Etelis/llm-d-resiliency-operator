// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"context"
	"net/http"
	"strconv"
	"time"
)

// LocalReadiness checks the external-LB rank behind the Pod gate. Paused and
// dead ranks can still return HTTP 200 on the server health endpoint.
func LocalReadiness(index, port int, token string) func(context.Context) bool {
	probe := &Engine{
		options: Options{Timeout: 1500 * time.Millisecond}, apiKey: token,
		client: &http.Client{
			Transport:     &http.Transport{IdleConnTimeout: 10 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	address := "127.0.0.1:" + strconv.Itoa(port)
	return func(ctx context.Context) bool {
		current := &rank{Rank: index, Address: address}
		probe.read(ctx, current)
		return current.serving() && (current.FTState == "" && current.RequestID == "" ||
			current.FTState == "completed" && current.RequestID != "" && len(current.RequestID) <= 128)
	}
}
