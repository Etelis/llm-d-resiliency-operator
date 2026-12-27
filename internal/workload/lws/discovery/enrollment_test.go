// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"strings"
	"testing"
	"testing/synctest"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	eg "github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestEnrollmentLimits(t *testing.T) {
	t.Parallel()
	src, _, set := setup(t)
	ctx := t.Context()
	lead := leader(0)
	lead.UID = types.UID(strings.Repeat("x", 65))
	must(t, src.Client.Create(ctx, lead))
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(set)}
	rec := &eg.Reconciler{Source: src, Client: src.Client, Reader: src.Reader, Namespace: src.Namespace}
	_, err := rec.Reconcile(ctx, req)
	must(t, err)
	group := &api.EngineGroup{}
	must(t, src.Reader.Get(ctx, req.NamespacedName, group))
	if len(group.Status.Replicas) != 0 || !meta.IsStatusConditionTrue(group.Status.Conditions, "EnrollmentLimited") ||
		!meta.IsStatusConditionTrue(group.Status.Conditions, "Blocked") {
		t.Fatalf("unbounded binding accepted: %+v", group.Status)
	}
	must(t, src.Client.Delete(ctx, lead))
	must(t, src.Client.Create(ctx, leader(0)))
	_, err = rec.Reconcile(ctx, req)
	must(t, err)
	must(t, src.Reader.Get(ctx, req.NamespacedName, group))
	if len(group.Status.Replicas) != 1 || !meta.IsStatusConditionFalse(group.Status.Conditions, "EnrollmentLimited") {
		t.Fatal("limit persisted after the oversized leader was replaced")
	}
}

func TestEncodedMemberBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		ctx := t.Context()
		pod := &corev1.Pod{}
		must(t, run.rec.Client.Get(ctx, client.ObjectKeyFromObject(run.pods[1]), pod))
		pod.Status.ContainerStatuses[0].ContainerID = strings.Repeat("<", 50)
		must(t, run.rec.Client.Status().Update(ctx, pod))
		held := run.tick()
		if why(held, "Blocked") != "CheckpointIdentityTooLarge" || r.Checkpointed(&held.State) || len(run.calls) > 0 {
			t.Fatalf("oversized identity reached checkpoint: %+v", held.State)
		}
	})
}
