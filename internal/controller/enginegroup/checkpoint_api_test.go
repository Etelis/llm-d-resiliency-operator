// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestCheckpointAPI(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run against a local API and etcd")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	control := &envtest.Environment{
		UseExistingCluster: ptr.To(false), BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "..", "deploy", "enginegroups", "crds")},
		ErrorIfCRDPathMissing: true, ControlPlaneStartTimeout: time.Minute,
	}
	config, err := control.Start()
	must(err)
	t.Cleanup(func() { must(control.Stop()) })
	scheme := runtime.NewScheme()
	must(corev1.AddToScheme(scheme))
	must(api.AddToScheme(scheme))
	store, err := client.New(config, client.Options{Scheme: scheme})
	must(err)
	ctx := t.Context()
	test := newReplicas(t, r.Command, 1)
	fixture, _, err := test.Load(ctx, test.key)
	must(err)
	row := fixture.Status.Replicas[0]
	row.Revision = "current"
	row.EngineState = `{"version":1,"step":"retry"}`
	owner := api.Ref{Name: "checkpoint", UID: "set"}
	group := &api.LWSRecovery{
		ObjectMeta: metav1.ObjectMeta{
			Name: "checkpoint", Namespace: "default",
			OwnerReferences: lwsOwner(owner.Name, owner.UID), Finalizers: []string{api.Finalizer},
		},
		Spec: api.GroupSpec{Role: "decode", LWS: owner, Set: owner},
	}
	must(store.Create(ctx, group))
	group.Status.Replicas = []api.ReplicaStatus{row}
	must(store.Status().Update(ctx, group))
	stale := group.DeepCopy()
	must(store.Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: group.Namespace}}))
	test.store, test.key = store, client.ObjectKeyFromObject(group)
	test.restart()
	test.fail = "uncertain"
	saved := test.tick(t).Replicas[0]
	if saved.Pending == nil || !saved.Pending.Issued || saved.Pending.Payload != "{}" || saved.EngineState != row.EngineState ||
		saved.Model != row.Model || saved.Version != r.Version || saved.Engine != row.Engine || saved.AttemptsRemaining != 7 {
		t.Fatalf("incomplete write-ahead record: %+v", saved)
	}
	if err := store.Status().Update(ctx, stale); !apierrors.IsConflict(err) {
		t.Fatalf("stale writer: %v", err)
	}
	test.restart()
	recovered := test.tick(t).Replicas[0]
	if recovered.Pending == nil || saved.Pending.ID != recovered.Pending.ID || test.calls[0].Load() != 1 {
		t.Fatal("leader change lost or replayed the pending command")
	}
}
