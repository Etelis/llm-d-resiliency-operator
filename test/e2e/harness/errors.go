// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import "errors"

var (
	errNoContext       = errors.New("e2e: set E2E_CONTEXT or KUBE_CONTEXT")
	errNoTLSServerName = errors.New("e2e: E2E_TLS_SERVER_NAME is required with E2E_SERVER")
	errNoVLLMImage     = errors.New("e2e: set E2E_VLLM_IMAGE or VLLM_IMAGE")
	errNoIROImage      = errors.New("e2e: set E2E_IRO_IMAGE or IRO_IMAGE")
)
