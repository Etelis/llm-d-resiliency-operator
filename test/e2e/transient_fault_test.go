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

// runTransientFault stalls one rank's engine past the collective timeout, so
// its peers report a fault and the group pauses with no member terminal. After
// the rank resumes, IRO retries with no membership change and the same members
// serve again.
func runTransientFault(tb harness.TB, env *harness.Env, config *harness.Config) {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	before := env.WaitServing(tb, config.Ranks)
	podBefore := env.PodState(tb)
	if err := env.Kube.AllCompletions(ctx, config, 6); err != nil {
		tb.Fatalf("baseline completions: %v", err)
	}
	logsBefore := env.IROLogs(tb)

	loadDone := startLoad(ctx, env, config)
	time.Sleep(config.KillDelay)
	requireLoadRunning(tb, loadDone, config)
	if output, err := env.Kube.StallRank(ctx, config, 3); err != nil {
		tb.Fatalf("stall rank 3: %v: %s", err, output)
	}

	recovering := env.WaitJournal(tb, config.Pause, func(journal harness.Journal) bool {
		return journal.Phase == "recovering" && strings.Contains(journal.Reason, "unhealthy")
	})
	if len(recovering.Excluded()) != 0 {
		tb.Fatalf("journal excludes a member while stalled: %v", recovering.Members)
	}
	if len(recovering.Members) != config.Ranks {
		tb.Fatalf("members while stalled = %d, want %d", len(recovering.Members), config.Ranks)
	}
	if output, err := env.Kube.ResumeRank(ctx, config, 3); err != nil {
		tb.Fatalf("resume rank 3: %v: %s", err, output)
	}

	after := env.WaitJournal(tb, config.Recovery, func(journal harness.Journal) bool {
		return journal.Phase == "serving" && journal.Reason == "verified" &&
			len(journal.Admitted()) == config.Ranks
	})
	env.WaitActivePorts(ctx, tb, after)
	if len(after.Excluded()) != 0 {
		tb.Fatalf("retry excluded a member: %v", after.Members)
	}
	if !slices.Equal(before.Admitted(), after.Admitted()) {
		tb.Fatalf("members changed: %v -> %v", before.Admitted(), after.Admitted())
	}

	logs := env.IROLogs(tb)
	if count := harness.CountMarker(logs, `"reconfig started"`) - harness.CountMarker(logsBefore, `"reconfig started"`); count != 1 {
		tb.Fatalf("reconfig started %d times, want 1", count)
	}
	line := harness.LastLineContaining(logs, `"reconfig started"`)
	if !strings.Contains(line, `reason="retry`) {
		tb.Fatalf("reconfig is not a retry: %s", line)
	}
	if !emptyField(line, "remove") {
		tb.Fatalf("retry removes a member: %s", line)
	}
	if !emptyField(line, "add") {
		tb.Fatalf("retry adds a member: %s", line)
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
	if err := env.Kube.AllCompletions(ctx, config, 6); err != nil {
		tb.Fatalf("completions after retry: %v", err)
	}
}
