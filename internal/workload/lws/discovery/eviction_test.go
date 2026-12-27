// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestEvictionDenied(t *testing.T) {
	for _, reason := range []string{"EvictionDeferred", "EvictionForbidden"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				reduced := run.until(r.Replace)
				store, ok := run.rec.Client.(client.WithWatch)
				if !ok {
					t.Fatal("watch client required")
				}
				victim := run.pods[3].DeepCopy()
				must(t, store.Get(t.Context(), client.ObjectKeyFromObject(victim), victim))
				attempts := 0
				wrapped := interceptor.NewClient(store, interceptor.Funcs{
					Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
						t.Error("direct deletion bypassed the disruption budget")
						return nil
					},
					SubResourceCreate: func(ctx context.Context, c client.Client, name string, pod, body client.Object,
						opts ...client.SubResourceCreateOption,
					) error {
						attempts++
						req, ok := body.(*policyv1.Eviction)
						if !ok || name != "eviction" || client.ObjectKeyFromObject(req) != client.ObjectKeyFromObject(victim) ||
							client.ObjectKeyFromObject(pod) != client.ObjectKeyFromObject(victim) || req.DeleteOptions == nil ||
							req.DeleteOptions.Preconditions == nil {
							t.Error("unexpected eviction")
							return d.ErrUnsafe
						}
						pre := req.DeleteOptions.Preconditions
						if pre.UID == nil || *pre.UID != victim.UID ||
							pre.ResourceVersion == nil || *pre.ResourceVersion != victim.ResourceVersion {
							t.Error("lost identity or version")
						}
						if attempts > 1 {
							return c.SubResource(name).Create(ctx, pod, body, opts...)
						}
						if reason == "EvictionForbidden" {
							return apierrors.NewForbidden(schema.GroupResource{Resource: "pods/eviction"}, victim.Name, d.ErrUnsafe)
						}
						return apierrors.NewTooManyRequests("disruption budget", 12)
					},
				})
				run.rec.Ops = &d.Operations{Reader: store, Client: wrapped, Namespace: "serving", Port: 8200}
				denied := run.tick()
				if why(denied, "Blocked") != reason || !meta.IsStatusConditionTrue(denied.State.Conditions, "Available") ||
					!meta.IsStatusConditionTrue(denied.State.Conditions, "Blocked") || denied.State.RouteID != reduced.State.RouteID ||
					denied.State.Pending == nil || denied.State.Pending.ID != reduced.State.Pending.ID {
					t.Fatalf("eviction refusal lost service or intent: %+v", denied.State)
				}
				run.tick()
				if attempts != 1 {
					t.Fatal("ignored backoff")
				}
				must(t, store.Get(t.Context(), client.ObjectKeyFromObject(victim), &corev1.Pod{}))
				time.Sleep(time.Minute)
				run.until("ReplacingWorker")
				if attempts != 2 {
					t.Fatal("eviction was not retried")
				}
			})
		})
	}
}
