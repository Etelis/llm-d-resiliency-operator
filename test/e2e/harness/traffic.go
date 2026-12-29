// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

const loadScript = `ranks=$1
tokens=$2
first=$3
model=$4
max_time=$5
prompt="Write a long story about the sea."
for rank in $ranks; do
  payload="{\"model\":\"$model\",\"prompt\":\"$prompt\",\"max_tokens\":$tokens,"
  payload="${payload}\"temperature\":0,\"ignore_eos\":true}"
  (
    curl -s -m "$max_time" "http://127.0.0.1:$((first + rank))/v1/completions" \
      -H 'Content-Type: application/json' \
      -d "$payload" \
      -o /dev/null -w "load dp$rank http=%{http_code} t=%{time_total}\n"
  ) &
done
wait`

// Load sends one long completion per rank so every engine is inside a data
// parallel step when the fault arrives. It blocks until every request ends or
// the context cancels the kubectl exec.
func (kube *Kube) Load(ctx context.Context, config *Config, ranks []int, tokens int) error {
	if tokens <= 0 || len(ranks) == 0 {
		return nil
	}
	rankList := make([]string, 0, len(ranks))
	for _, rank := range ranks {
		rankList = append(rankList, strconv.Itoa(rank))
	}
	output, err := kube.Exec(ctx, config.Namespace, config.Pod, config.Container, loadScript,
		strings.Join(rankList, " "), strconv.Itoa(tokens), strconv.Itoa(config.APIPort),
		config.Model, "120")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line != "" && !strings.Contains(line, "http=200") {
			return fmt.Errorf("load failed: %s", line)
		}
	}
	return nil
}

// AllRanks returns 0 through count-1.
func AllRanks(count int) []int {
	ranks := make([]int, count)
	for rank := range ranks {
		ranks[rank] = rank
	}
	return ranks
}
