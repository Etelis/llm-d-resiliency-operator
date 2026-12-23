// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

func Claims(rec *Reconciler, ctx context.Context, group *api.EngineGroup) (int, error) {
	b, err := rec.claims(ctx, group)
	return b.used, err
}
