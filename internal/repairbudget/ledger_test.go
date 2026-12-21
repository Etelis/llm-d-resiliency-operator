// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package repairbudget_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/repairbudget"
)

func group(name, owner string) *api.EngineGroup {
	return &api.EngineGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "serving", UID: types.UID(name)},
		Spec:       api.GroupSpec{Set: api.Ref{Name: "set", UID: types.UID(owner)}},
		Status:     api.GroupStatus{Reservation: &api.Reservation{ID: name + "-request"}},
	}
}

func owner(g *api.EngineGroup) *metav1.OwnerReference {
	return &metav1.OwnerReference{
		APIVersion: "disaggregatedset.x-k8s.io/v1", Kind: "DisaggregatedSet",
		Name: g.Spec.Set.Name, UID: g.Spec.Set.UID, Controller: ptr.To(true),
	}
}

func setup(t *testing.T, groups ...*api.EngineGroup) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	writer := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&api.EngineGroup{}).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch,
			obj client.Object, opts ...client.CreateOption,
		) error {
			if obj.GetUID() == "" {
				obj.SetUID(types.UID("lease-" + obj.GetName()))
			}
			return c.Create(ctx, obj, opts...)
		}}).Build()
	for _, g := range groups {
		if err := writer.Create(t.Context(), g); err != nil {
			t.Fatal(err)
		}
	}
	return writer
}

func TestContendedAdmission(t *testing.T) {
	t.Parallel()
	left, right, other := group("decode", "one"), group("prefill", "one"), group("separate", "two")
	store := setup(t, left, right, other)
	var wg sync.WaitGroup
	winners := make(chan *api.EngineGroup, 2)
	ctx := t.Context()
	for _, g := range []*api.EngineGroup{left, right} {
		wg.Go(func() {
			ledger := repairbudget.Ledger{Reader: store, Writer: store}
			uid, err := ledger.Claim(ctx, g, owner(g), 1)
			if err != nil {
				if !apierrors.IsConflict(err) && !apierrors.IsAlreadyExists(err) && !errors.Is(err, repairbudget.ErrFull) {
					t.Error(err)
				}
				return
			}
			g.Status.Reservation.LeaseUID = uid
			if err := store.Status().Update(ctx, g); err != nil {
				t.Error(err)
			}
			winners <- g
		})
	}
	wg.Wait()
	if len(winners) != 1 {
		t.Fatalf("%d admissions for a single slot", len(winners))
	}
	first := <-winners
	next := left
	if first == left {
		next = right
	}
	ledger := repairbudget.Ledger{Reader: store, Writer: store}
	if err := ledger.Check(ctx, first); !errors.Is(err, repairbudget.ErrLost) {
		t.Fatal("unarmed reservation authorized")
	}
	if _, err := ledger.Claim(ctx, first, owner(first), 1); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Check(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Claim(ctx, next, owner(next), 1); !errors.Is(err, repairbudget.ErrFull) {
		t.Fatal(err)
	}
	if _, err := ledger.Claim(ctx, other, owner(other), 1); err != nil {
		t.Fatal(err)
	}
	first.Status.Reservation.Releasing = true
	if err := store.Status().Update(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Release(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Claim(ctx, next, owner(next), 1); err != nil {
		t.Fatal(err)
	}
}

func TestLostLedgerCannotReissueOccupiedSlot(t *testing.T) {
	t.Parallel()
	first, other := group("first", "one"), group("next", "one")
	store := setup(t, first, other)
	ledger := repairbudget.Ledger{Reader: store, Writer: store}
	ctx := t.Context()
	uid, err := ledger.Claim(ctx, first, owner(first), 1)
	if err != nil {
		t.Fatal(err)
	}
	first.Status.Reservation.LeaseUID = uid
	if err := store.Status().Update(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteAllOf(ctx, &coordinationv1.Lease{}, client.InNamespace(first.Namespace)); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.Claim(ctx, other, owner(other), 1); !errors.Is(err, repairbudget.ErrLost) {
		t.Fatal(err)
	}
	if err := ledger.Check(ctx, first); err == nil {
		t.Fatal("unfenced execution")
	}
}

func TestReclaimOnlyUnarmedOrphans(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"provisional", "armed"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			first, next := group("one", "same"), group("two", "same")
			store := setup(t, first, next)
			ledger := repairbudget.Ledger{Reader: store, Writer: store}
			ctx := t.Context()
			uid, err := ledger.Claim(ctx, first, owner(first), 1)
			if err != nil {
				t.Fatal(err)
			}
			if state == "armed" {
				first.Status.Reservation.LeaseUID = uid
				if err := store.Status().Update(ctx, first); err != nil {
					t.Fatal(err)
				}
				if _, err := ledger.Claim(ctx, first, owner(first), 1); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Delete(ctx, first); err != nil {
				t.Fatal(err)
			}
			_, err = ledger.Claim(ctx, next, owner(next), 1)
			if state == "armed" && !errors.Is(err, repairbudget.ErrFull) || state == "provisional" && err != nil {
				t.Fatalf("orphaned %s holder: %v", state, err)
			}
		})
	}
}
