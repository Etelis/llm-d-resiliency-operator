// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"time"

	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Persist backoff because another replica's watch event can wake this key immediately.
func (rec *Reconciler) evict(ctx context.Context, job *work, view *r.Topology, cfg *r.Config) error {
	action := job.State.Pending
	if next := action.EvictionRetryAt; next != nil && time.Now().Before(next.Time) {
		job.delay = min(cfg.ObservationInterval, time.Until(next.Time))
		return nil
	}
	err := rec.Ops.Replace(ctx, &job.Replica, view)
	reason := "EvictionDeferred"
	switch {
	case err == nil, apierrors.IsNotFound(err):
		action.EvictionRetryAt = nil
		job.report(false, "ReplacingWorker")
		return nil
	case apierrors.HasStatusCause(err, policyv1.DisruptionBudgetCause):
		reason = "DisruptionBudgetDenied"
	case apierrors.IsForbidden(err):
		reason = "EvictionForbidden"
	case apierrors.IsConflict(err):
		reason = "EvictionConflict"
	case !apierrors.IsTooManyRequests(err):
		return retry(err)
	}
	seconds, _ := apierrors.SuggestsClientDelay(err)
	wait := max(cfg.ObservationInterval, 5*time.Second, time.Duration(seconds)*time.Second)
	next := metav1.NewTime(time.Now().Add(wait + time.Second).Truncate(time.Second))
	action.EvictionRetryAt = &next
	job.report(true, reason)
	job.delay = cfg.ObservationInterval
	return nil
}
