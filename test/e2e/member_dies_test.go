// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/llm-d/llm-d-resiliency-operator/test/e2e/harness"
)

// runMemberDies kills one rank's engine while every rank generates. IRO must
// remove that rank in one reconfig, keep the surviving members serving, and
// leave the Pod and the group identity untouched.
func runMemberDies(tb harness.TB, env *harness.Env, config *harness.Config) {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	before := env.WaitServing(tb, config.Ranks)
	deadKey := before.KeyForRank(2)
	if deadKey == "" {
		tb.Fatalf("journal has no dp2 member: %v", before.MemberIDs())
	}
	podBefore := env.PodState(tb)
	if err := env.Kube.AllCompletions(ctx, config, 6); err != nil {
		tb.Fatalf("baseline completions: %v", err)
	}
	logsBefore := env.IROLogs(tb)

	loadDone := startLoad(ctx, env, config)
	time.Sleep(config.KillDelay)
	requireLoadRunning(tb, loadDone, config)
	if output, err := env.Kube.KillRank(ctx, config, 2); err != nil {
		tb.Fatalf("kill rank 2: %v: %s", err, output)
	}

	after := env.WaitJournal(tb, config.Recovery, func(journal harness.Journal) bool {
		return journal.Phase == "serving" && journal.Reason == "verified" &&
			len(journal.Admitted()) == config.Ranks-1
	})
	env.WaitActivePorts(ctx, tb, after)
	if state := after.Members[deadKey]; state != "excluded" {
		tb.Fatalf("dead member %s state = %q, want excluded; journal %v", deadKey, state, after.Tally())
	}
	expected := make([]string, 0, config.Ranks-1)
	for _, id := range before.MemberIDs() {
		if id != deadKey {
			expected = append(expected, id)
		}
	}
	if !slices.Equal(after.Admitted(), expected) {
		tb.Fatalf("admitted members = %v, want %v", after.Admitted(), expected)
	}

	logs := env.IROLogs(tb)
	if count := harness.CountMarker(logs, `"reconfig started"`) - harness.CountMarker(logsBefore, `"reconfig started"`); count != 1 {
		tb.Fatalf("reconfig started %d times, want 1", count)
	}
	line := harness.LastLineContaining(logs, `"reconfig started"`)
	if !strings.Contains(line, deadKey) {
		tb.Fatalf("reconfig does not remove %s: %s", deadKey, line)
	}
	if !strings.Contains(line, "remove dead") {
		tb.Fatalf("reconfig is not a remove: %s", line)
	}
	if !emptyField(line, "add") {
		tb.Fatalf("reconfig adds a member: %s", line)
	}
	resets := harness.CountMarker(logs, `"group reset requested"`) - harness.CountMarker(logsBefore, `"group reset requested"`)
	if resets != 0 {
		tb.Fatalf("group reset requested %d times, want 0", resets)
	}

	podAfter := env.PodState(tb)
	if podBefore.UID != podAfter.UID || podBefore.Restarts != podAfter.Restarts {
		tb.Fatalf("Pod changed: uid %s -> %s, restarts %d -> %d",
			podBefore.UID, podAfter.UID, podBefore.Restarts, podAfter.Restarts)
	}

	for _, rank := range []int{0, 1, 3} {
		code, err := env.Kube.Completion(ctx, config, rank, 6)
		if err != nil {
			tb.Fatalf("survivor rank %d completion: %v", rank, err)
		}
		if code != 200 {
			tb.Fatalf("survivor rank %d completion returned HTTP %d", rank, code)
		}
	}
}
