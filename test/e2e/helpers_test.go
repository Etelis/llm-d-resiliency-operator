// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"context"
	"strings"

	"github.com/llm-d/llm-d-resiliency-operator/test/e2e/harness"
)

// emptyField reports whether a reconfig log line shows the field empty. IRO's
// text log uses remove=null and add=[], while older structured output used
// JSON keys; accept both shapes.
func emptyField(line, field string) bool {
	for _, marker := range []string{
		field + "=null", field + "=[]",
		`"` + field + `":null`, `"` + field + `":[]`,
	} {
		if strings.Contains(line, marker) {
			return true
		}
	}
	return false
}

// startLoad starts one long completion per rank and returns a channel carrying
// the result when every request ends. The channel is buffered so a test that
// ends early does not block the sender.
func startLoad(ctx context.Context, env *harness.Env, config *harness.Config) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- env.Kube.Load(ctx, config, harness.AllRanks(config.Ranks), config.LoadTokens)
	}()
	return done
}

// requireLoadRunning fails when the load already returned before the fault.
// Without this check a failed kubectl exec or a finished request leaves the
// engine idle and the fault scenario runs with no traffic in flight.
func requireLoadRunning(tb harness.TB, done <-chan error, config *harness.Config) {
	tb.Helper()
	if config.LoadTokens <= 0 {
		return
	}
	select {
	case err := <-done:
		if err != nil {
			tb.Fatalf("load finished before the fault: %v", err)
		}
		tb.Fatalf("load finished before the fault; no request was in flight")
	default:
	}
}
