// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm

import (
	"bytes"
	"context"
	"errors"
	"net/http"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

var errBusy = errors.New("engine drain unconfirmed")

func (driver *Runtime) Idle(ctx context.Context, target *r.Target, peers []api.Member) error {
	if !driver.enabled || !target.Recover || len(peers) == 0 {
		return errUnsupported
	}
	for i := range peers {
		peer := &peers[i]
		if !bound(target, peer) || peer.Instance == "" {
			return errUnsupported
		}
		address := driver.address(&target.Endpoints[peer.Slot])
		data, code, err := driver.engine.call(ctx, http.MethodGet, address, "/metrics", nil)
		if err != nil || code != http.StatusOK || !idle(data) {
			return errBusy
		}
	}
	return nil
}

func idle(data []byte) bool {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	gauges, err := parser.TextToMetricFamilies(bytes.NewReader(data))
	if err != nil {
		return false
	}
	for _, key := range []string{"vllm:num_requests_running", "vllm:num_requests_waiting"} {
		metrics := gauges[key].GetMetric()
		if len(metrics) == 0 {
			return false
		}
		for _, metric := range metrics {
			if metric.Gauge == nil || metric.Gauge.Value == nil || metric.Gauge.GetValue() != 0 {
				return false
			}
		}
	}
	return true
}
