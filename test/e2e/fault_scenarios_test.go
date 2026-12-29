// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"

	"github.com/llm-d/llm-d-resiliency-operator/test/e2e/harness"
)

var _ = Describe("IRO fault recovery", Ordered, func() {
	var (
		config *harness.Config
		env    *harness.Env
	)

	BeforeAll(func() {
		config = harness.FromEnv()
		if config.Context == "" {
			Skip("set E2E_CONTEXT or KUBE_CONTEXT to run the e2e scenarios")
		}
		env = harness.Setup(context.Background(), GinkgoT(), config)
	})

	BeforeEach(func() {
		if err := env.Recreate(context.Background(), GinkgoT()); err != nil {
			Fail(fmt.Sprintf("recreate fresh group: %v", err))
		}
	})

	AfterAll(func() {
		if env == nil {
			return
		}
		if config.Restore {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			if err := env.EnsureFull(ctx, GinkgoT()); err != nil {
				GinkgoWriter.Printf("restore after suite: %v\n", err)
			}
		}
		env.Cleanup(context.Background(), GinkgoT())
	})

	It("recovers from a transient fault with one retry", func() {
		DeferCleanup(func() {
			resumeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if output, err := env.Kube.ResumeRank(resumeCtx, config, 3); err != nil {
				GinkgoWriter.Printf("resume rank 3 after transient spec: %v: %s\n", err, output)
			}
		})
		runTransientFault(GinkgoT(), env, config)
	})

	It("removes a dead member with one reconfig", func() {
		runMemberDies(GinkgoT(), env, config)
	})
})
