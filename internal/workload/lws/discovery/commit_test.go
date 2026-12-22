// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

var errInterrupted = errors.New("status update interrupted")

func (run *flow) interceptStatus(fault string, compete func()) {
	store, ok := run.rec.Client.(client.WithWatch)
	if !ok {
		run.t.Fatal("watch client required")
	}
	run.rec.Client = interceptor.NewClient(store, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, writer client.Client, name string, obj client.Object,
			options ...client.SubResourceUpdateOption,
		) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			group, ok := obj.(*api.EngineGroup)
			issued := ok && group.Status.Pending != nil && group.Status.Pending.Issued
			if issued && fault == "release" {
				compete()
			}
			if issued && fault == "before" {
				return errInterrupted
			}
			if err := writer.SubResource(name).Update(ctx, obj, options...); err != nil {
				return err
			}
			if issued && fault == "deadline" {
				time.Sleep(2 * time.Minute)
			}
			if issued && fault == "after" {
				return errInterrupted
			}
			if issued && fault == "policy" {
				cm := &corev1.ConfigMap{}
				if err := store.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: r.ConfigName}, cm); err != nil {
					return err
				}
				cm.Data["maxConcurrentGrowthPerSet"] = "2"
				return store.Update(ctx, cm)
			}
			return nil
		},
	})
}

func TestIssueStatusWriteBoundary(t *testing.T) {
	t.Parallel()
	for _, fault := range []string{"before", "after", "policy", "deadline"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				pause := run.until(r.Pause)
				original := run.rec.Client
				run.interceptStatus(fault, nil)
				time.Sleep(time.Second)
				_, err := run.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: run.key})
				interrupted := fault == "before" || fault == "after"
				if !interrupted && err != nil || interrupted && !errors.Is(err, errInterrupted) {
					t.Fatal(err)
				}
				run.rec.Client = original
				group := &api.EngineGroup{}
				must(t, original.Get(t.Context(), run.key, group))
				if len(run.calls) > 0 || group.Status.Pending.ID != pause.Status.Pending.ID ||
					group.Status.Pending.Issued != (fault == "after") {
					t.Fatal("incorrect dispatch at status write boundary")
				}
				if fault == "after" {
					time.Sleep(2 * time.Minute)
					run.until("OutcomeUnknown")
					if len(run.calls) > 0 {
						t.Fatal("replayed after lost status acknowledgement")
					}
					return
				}
				run.until("ServiceVerified")
				if len(run.calls) != 6 {
					t.Fatal("known unsent command did not progress", run.calls)
				}
			})
		})
	}
}
