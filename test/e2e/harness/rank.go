// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const statusScript = `first=$1
rank=$2
curl -s -m 5 "http://127.0.0.1:$((first + rank))/v1/fault_tolerance/status"`

const completionScript = `first=$1
rank=$2
model=$3
max_tokens=$4
curl -s -m 120 -o /dev/null -w '%{http_code}' \
  "http://127.0.0.1:$((first + rank))/v1/completions" \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"$model\",\"prompt\":\"The capital of France is\",\"max_tokens\":$max_tokens,\"temperature\":0}"`

// RankStatus reads one rank's /v1/fault_tolerance/status from inside the Pod.
func (kube *Kube) RankStatus(ctx context.Context, config *Config, rank int) (string, error) {
	output, err := kube.Exec(ctx, config.Namespace, config.Pod, config.Container, statusScript,
		strconv.Itoa(config.APIPort), strconv.Itoa(rank))
	if err != nil {
		return "", err
	}
	var payload struct {
		Engines []struct {
			Status string `json:"status"`
		} `json:"engines"`
	}
	if err := json.Unmarshal([]byte(output), &payload); err != nil {
		return "", fmt.Errorf("decode rank %d status %q: %w", rank, strings.TrimSpace(output), err)
	}
	if len(payload.Engines) == 0 {
		return "", fmt.Errorf("rank %d status has no engines", rank)
	}
	return payload.Engines[0].Status, nil
}

// Completion sends a short completion to one rank and returns the HTTP code.
// A transient kubectl exec failure such as an EOF on the stream is retried.
func (kube *Kube) Completion(ctx context.Context, config *Config, rank, maxTokens int) (int, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		output, err := kube.Exec(ctx, config.Namespace, config.Pod, config.Container, completionScript,
			strconv.Itoa(config.APIPort), strconv.Itoa(rank), config.Model, strconv.Itoa(maxTokens))
		if err == nil {
			code, parseErr := strconv.Atoi(strings.TrimSpace(output))
			if parseErr == nil {
				return code, nil
			}
			lastErr = fmt.Errorf("decode rank %d completion code %q: %w", rank, output, parseErr)
		} else {
			lastErr = err
		}
		if attempt == 2 {
			break
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return 0, lastErr
}

// AllCompletions sends a completion to every rank and reports the first failure.
func (kube *Kube) AllCompletions(ctx context.Context, config *Config, maxTokens int) error {
	for rank := 0; rank < config.Ranks; rank++ {
		code, err := kube.Completion(ctx, config, rank, maxTokens)
		if err != nil {
			return err
		}
		if code != 200 {
			return fmt.Errorf("rank %d completion returned HTTP %d", rank, code)
		}
	}
	return nil
}
