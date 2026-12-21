// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestGrowthAdmissionAcrossManagers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scheme := runtime.NewScheme()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(api.AddToScheme(scheme))
	store := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.EngineGroup{}).Build()
	old, current := enginegroup.Reconciler{Reader: store}, enginegroup.Reconciler{Reader: store}
	group := func(name, set string) *api.EngineGroup {
		t.Helper()
		g := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "serving", UID: types.UID(name), Finalizers: []string{api.Finalizer},
		}, Spec: api.GroupSpec{Set: api.Ref{Name: "shared", UID: types.UID(set)}, Role: name}}
		must(store.Create(ctx, g))
		return g
	}
	claim := func(g *api.EngineGroup, value string) {
		t.Helper()
		g.Status.GrowthClaim = value
		must(store.Status().Update(ctx, g))
	}
	check := func(rec *enginegroup.Reconciler, g *api.EngineGroup, limit int, want bool) {
		t.Helper()
		ok, err := enginegroup.CanGrow(rec, ctx, g, limit)
		must(err)
		if ok != want {
			t.Fatalf("%s limit %d: admitted=%t, want %t", g.Name, limit, ok, want)
		}
	}
	first, second, third, last := group("first", "u"), group("second", "u"), group("third", "u"), group("last", "u")
	claim(group("other", "different"), api.GrowthAdmitted)
	for _, g := range []*api.EngineGroup{first, second, third, last} {
		check(&old, g, 1, true)
	}
	// An old manager's admit for the first group is in flight after a successful scan.
	claim(first, api.GrowthPending)
	check(&old, first, 1, true)
	claim(second, api.GrowthPending)
	check(&current, second, 1, false)
	check(&current, second, 2, true)
	claim(third, api.GrowthPending)
	claim(last, api.GrowthPending)
	check(&current, third, 2, false)
	check(&current, last, 2, false)
	// Backing out is conditional. An old approval cannot displace a retry.
	delayed := second.DeepCopy()
	claim(second, "")
	claim(second, api.GrowthPending)
	if _, err := enginegroup.CanGrow(&old, ctx, delayed, 2); err == nil {
		t.Fatalf("stale claim: %v", err)
	}
	delayed.Status.GrowthClaim = api.GrowthAdmitted
	if err := store.Status().Update(ctx, delayed); !apierrors.IsConflict(err) {
		t.Fatalf("late admission: %v", err)
	}
	claim(first, api.GrowthAdmitted)
	claim(second, "")
	claim(third, "")
	must(store.Delete(ctx, first))
	// Terminating participants still count until their finalizer is gone.
	check(&current, last, 1, false)
	check(&current, last, 2, true)
	last.Finalizers = nil
	if _, err := enginegroup.CanGrow(&current, ctx, last, 2); !errors.Is(err, r.ErrCheckpoint) {
		t.Fatalf("unprotected claim: %v", err)
	}
}
