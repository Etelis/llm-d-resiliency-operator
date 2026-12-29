// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness_test

import (
	"slices"
	"testing"

	"github.com/llm-d/llm-d-resiliency-operator/test/e2e/harness"
)

func TestJournalTallyAndMemberSelection(t *testing.T) {
	t.Parallel()
	journal := harness.Journal{
		Phase:  "serving",
		Reason: "test",
		Members: map[string]string{
			"dp0@a": "admitted",
			"dp1@a": "admitted",
			"dp2@a": "excluded",
			"dp3@a": "unknown",
		},
	}
	if got := journal.Tally()["admitted"]; got != 2 {
		t.Fatalf("admitted tally = %d, want 2", got)
	}
	if got := journal.Tally()["excluded"]; got != 1 {
		t.Fatalf("excluded tally = %d, want 1", got)
	}
	if got := journal.Admitted(); !slices.Equal(got, []string{"dp0@a", "dp1@a"}) {
		t.Fatalf("admitted = %v", got)
	}
	if got := journal.Excluded(); !slices.Equal(got, []string{"dp2@a"}) {
		t.Fatalf("excluded = %v", got)
	}
	if got := journal.KeyForRank(2); got != "dp2@a" {
		t.Fatalf("key for rank 2 = %q", got)
	}
	if got := journal.KeyForRank(4); got != "" {
		t.Fatalf("key for absent rank = %q", got)
	}
}
