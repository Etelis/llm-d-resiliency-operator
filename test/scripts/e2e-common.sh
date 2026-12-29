#!/usr/bin/env bash
# Shared entry point for the IRO e2e scenarios. It mirrors the llm-d-router
# test/scripts harness: one context variable, keep-on-failure, and a single
# go test invocation behind the Makefile.
set -Eeuo pipefail

run_e2e() {
  local context="${E2E_CONTEXT:-${KUBE_CONTEXT:-}}"
  if [[ -z "$context" ]]; then
    echo "set KUBE_CONTEXT or E2E_CONTEXT to the cluster that holds the e2e group" >&2
    exit 2
  fi
  if [[ "${E2E_KIND:-false}" == "true" ]]; then
    echo "the Kind overlay is the next step; this harness currently targets an existing cluster" >&2
    exit 2
  fi
  export E2E_CONTEXT="$context"
  export E2E_KEEP_CLUSTER_ON_FAILURE="${E2E_KEEP_CLUSTER_ON_FAILURE:-false}"
  local focus="${E2E_FOCUS:-.}"
  local timeout="${E2E_TIMEOUT:-45m}"
  go test -tags=e2e ./test/e2e -count=1 -timeout "$timeout" -run TestE2E -v \
    -args -ginkgo.focus="$focus" -ginkgo.no-color
}
