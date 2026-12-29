// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package harness holds the shared setup, fixtures, faults, traffic and
// assertions for the end-to-end scenarios. It is the IRO counterpart of the
// llm-d-router test/e2e/utils package.
package harness

import (
	"os"
	"strconv"
	"testing"
	"time"
)

// Config is the environment of one e2e run. Every field has a default except
// the cluster context, the namespace, and the two images.
type Config struct {
	Context       string
	Server        string
	TLSServerName string
	Kubeconfig    string

	Namespace string
	LWSName   string
	Pod       string
	Container string
	Ranks     int
	APIPort   int
	RPCPort   int

	StateCM       string
	Model         string
	IRODeployment string
	IRONamespace  string
	VLLMImage     string
	IROImage      string
	PullSecret    string
	ModelCachePVC string
	SRIOVNetwork  string
	GPUResource   string
	RDMAResource  string
	SRIOVResource string
	LoadTokens    int
	KillDelay     time.Duration
	Startup       time.Duration
	Recovery      time.Duration
	Pause         time.Duration
	KeepOnFailure bool
	DeleteNS      bool
	ApplyFixtures bool
	Restore       bool
	Kind          bool
}

// FromEnv builds the configuration from the environment. It accepts the
// names the scripts in hack/e2e already use, with an E2E_ prefix preferred.
func FromEnv() *Config {
	cfg := &Config{
		Context:       firstEnv("E2E_CONTEXT", "KUBE_CONTEXT"),
		Server:        firstEnv("E2E_SERVER", "KUBE_SERVER"),
		TLSServerName: firstEnv("E2E_TLS_SERVER_NAME", "KUBE_TLS_SERVER_NAME"),
		Kubeconfig:    os.Getenv("KUBECONFIG"),
		Namespace:     firstEnvDefault("iro-e2e", "E2E_NAMESPACE", "NAMESPACE"),
		LWSName:       firstEnvDefault("dsv2lite", "E2E_LWS_NAME", "LWS_NAME"),
		Container:     firstEnvDefault("vllm", "E2E_CONTAINER", "CONTAINER"),
		Ranks:         intEnv(4, "E2E_RANKS", "RANKS"),
		APIPort:       intEnv(8000, "E2E_API_PORT", "APIPORT"),
		RPCPort:       intEnv(5555, "E2E_RPC_PORT", "RPC_PORT"),
		Model:         firstEnvDefault("deepseek-ai/DeepSeek-V2-Lite", "E2E_MODEL", "MODEL"),
		IRODeployment: firstEnvDefault("iro", "E2E_IRO_DEPLOYMENT", "IRO_DEPLOY"),
		VLLMImage:     firstEnv("E2E_VLLM_IMAGE", "VLLM_IMAGE"),
		IROImage:      firstEnv("E2E_IRO_IMAGE", "IRO_IMAGE"),
		PullSecret:    firstEnvDefault("ghcr-pull-secret", "E2E_IMAGE_PULL_SECRET", "IMAGE_PULL_SECRET"),
		ModelCachePVC: firstEnvDefault("model-cache-pvc", "E2E_MODEL_CACHE_PVC", "MODEL_CACHE_PVC"),
		SRIOVNetwork:  firstEnvDefault("default/compute-p1v0", "E2E_SRIOV_NETWORK", "SRIOV_NETWORK"),
		GPUResource:   firstEnvDefault("nvidia.com/gpu", "E2E_GPU_RESOURCE", "GPU_RESOURCE"),
		RDMAResource:  firstEnvDefault("rdma/roce_gdr", "E2E_RDMA_RESOURCE", "RDMA_RESOURCE"),
		SRIOVResource: firstEnvDefault("openshift.io/p1_sriov_nodepolicy", "E2E_SRIOV_RESOURCE", "SRIOV_RESOURCE"),
		LoadTokens:    intEnv(16384, "E2E_LOAD_TOKENS", "LOAD_TOKENS"),
		KillDelay:     secondsEnv(6, "E2E_KILL_DELAY", "KILL_DELAY"),
		Startup:       secondsEnv(1800, "E2E_STARTUP_TIMEOUT", "STARTUP_TIMEOUT"),
		Recovery:      secondsEnv(300, "E2E_RECOVERY_TIMEOUT", "RECOVERY_TIMEOUT"),
		Pause:         secondsEnv(120, "E2E_PAUSE_TIMEOUT", "PAUSE_TIMEOUT"),
		KeepOnFailure: boolEnv("E2E_KEEP_CLUSTER_ON_FAILURE"),
		DeleteNS:      !boolEnv("E2E_KEEP_NAMESPACE"),
		ApplyFixtures: !boolEnv("E2E_NO_APPLY"),
		Restore:       !boolEnv("E2E_NO_RESTORE"),
		Kind:          boolEnv("E2E_KIND"),
	}
	cfg.Pod = firstEnvDefault(cfg.LWSName+"-0", "E2E_POD", "POD")
	cfg.StateCM = firstEnvDefault(cfg.LWSName+"-ft-state", "E2E_STATE_CM", "STATE_CM")
	cfg.IRONamespace = firstEnvDefault(cfg.Namespace, "E2E_IRO_NAMESPACE", "IRO_NAMESPACE")
	return cfg
}

// Skip marks the test skipped when no cluster context was supplied. The e2e
// scripts set E2E_CONTEXT from KUBE_CONTEXT.
func (cfg *Config) Skip(t *testing.T) {
	t.Helper()
	if cfg.Context == "" {
		t.Skip("set E2E_CONTEXT or KUBE_CONTEXT to run the e2e scenarios")
	}
}

// Validate reports the settings that cannot be defaulted.
func (cfg *Config) Validate() error {
	if cfg.Context == "" {
		return errNoContext
	}
	if cfg.Server != "" && cfg.TLSServerName == "" {
		return errNoTLSServerName
	}
	if cfg.ApplyFixtures && cfg.VLLMImage == "" {
		return errNoVLLMImage
	}
	if cfg.ApplyFixtures && cfg.IROImage == "" {
		return errNoIROImage
	}
	return nil
}

func firstEnv(names ...string) string {
	for _, name := range names {
		if value := os.Getenv(name); value != "" {
			return value
		}
	}
	return ""
}

func firstEnvDefault(fallback string, names ...string) string {
	if value := firstEnv(names...); value != "" {
		return value
	}
	return fallback
}

func intEnv(fallback int, names ...string) int {
	if value := firstEnv(names...); value != "" {
		parsed, err := strconv.Atoi(value)
		if err == nil {
			return parsed
		}
	}
	return fallback
}

func secondsEnv(fallback int, names ...string) time.Duration {
	return time.Duration(intEnv(fallback, names...)) * time.Second
}

func boolEnv(names ...string) bool {
	value := firstEnv(names...)
	return value == "true" || value == "1"
}
