// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness_test

import (
	"strings"
	"testing"

	"github.com/llm-d/llm-d-resiliency-operator/test/e2e/harness"
)

func TestRenderReplacesOnlyAllowlistedVariables(t *testing.T) {
	t.Parallel()
	template := "namespace: ${NAMESPACE}\naddress: ${LWS_LEADER_ADDRESS}\nrank: ${i}\n"
	got := harness.Render(template, map[string]string{"NAMESPACE": "e2e"}, []string{"NAMESPACE"})
	if !strings.Contains(got, "namespace: e2e") {
		t.Fatalf("allowlisted variable not replaced: %q", got)
	}
	if !strings.Contains(got, "${LWS_LEADER_ADDRESS}") || !strings.Contains(got, "${i}") {
		t.Fatalf("container shell variables were replaced: %q", got)
	}
}

func TestRenderUsesEmptyValueForMissingAllowedVariable(t *testing.T) {
	t.Parallel()
	got := harness.Render("image: ${VLLM_IMAGE}", nil, []string{"VLLM_IMAGE"})
	if got != "image: " {
		t.Fatalf("missing allowed variable = %q, want empty", got)
	}
}
