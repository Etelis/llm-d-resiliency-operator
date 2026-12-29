// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	_ "embed"
	"strconv"
)

//go:embed scripts/kill-rank.sh
var killRankScript string

//go:embed scripts/stall-rank.sh
var stallRankScript string

// KillRank sends SIGKILL to one rank's EngineCore inside the Pod, leaving the
// API server up when the engine image keeps it alive on engine death.
func (kube *Kube) KillRank(ctx context.Context, config *Config, rank int) (string, error) {
	return kube.Exec(ctx, config.Namespace, config.Pod, config.Container, killRankScript, strconv.Itoa(rank))
}

// StallRank sends SIGSTOP to one rank's EngineCore so its peers time out and
// report a fault while the process and its API server stay alive.
func (kube *Kube) StallRank(ctx context.Context, config *Config, rank int) (string, error) {
	return kube.Exec(ctx, config.Namespace, config.Pod, config.Container, stallRankScript,
		strconv.Itoa(rank), "pause")
}

// ResumeRank sends SIGCONT to the stalled rank.
func (kube *Kube) ResumeRank(ctx context.Context, config *Config, rank int) (string, error) {
	return kube.Exec(ctx, config.Namespace, config.Pod, config.Container, stallRankScript,
		strconv.Itoa(rank), "resume")
}
