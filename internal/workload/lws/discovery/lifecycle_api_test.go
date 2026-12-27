// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	eg "github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestLifecycleAPI(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run against a local API and etcd")
	}
	control := &envtest.Environment{
		UseExistingCluster: ptr.To(false), BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:        []string{filepath.Join("..", "..", "..", "..", "deploy", "enginegroups", "crds")},
		ErrorIfCRDPathMissing:    true,
		ControlPlaneStartTimeout: time.Minute,
	}
	config, err := control.Start()
	must(t, err)
	t.Cleanup(func() { must(t, control.Stop()) })
	scheme := runtime.NewScheme()
	must(t, corev1.AddToScheme(scheme))
	must(t, policyv1.AddToScheme(scheme))
	must(t, api.AddToScheme(scheme))
	store, err := client.New(config, client.Options{Scheme: scheme})
	must(t, err)
	t.Run("Eviction", func(t *testing.T) { checkEviction(t, store) })
	t.Run("Capacity", func(t *testing.T) { checkCapacity(t, store) })
}

func createGroup(t *testing.T, store client.Client, name string) *api.EngineGroup {
	t.Helper()
	group := &api.EngineGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Finalizers: []string{api.Finalizer}},
		Spec:       api.GroupSpec{Role: "decode", LWS: api.Ref{Name: name, UID: "lws"}, Set: api.Ref{Name: "set", UID: "set"}},
	}
	must(t, store.Create(t.Context(), group))
	return group
}

func checkEviction(t *testing.T, store client.Client) {
	t.Helper()
	ctx := t.Context()
	group := createGroup(t, store, "eviction")
	labels := map[string]string{"app": "unhealthy"}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "excluded", Namespace: "default", Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: "example.org/test"}}},
	}
	must(t, store.Create(ctx, pod))
	pod.Annotations = map[string]string{d.Ports: "", d.GateID: gate.Stamp(group.UID, "drain", pod.UID, false)}
	must(t, store.Update(ctx, pod))
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.0.2"
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	must(t, store.Status().Update(ctx, pod))
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "protect", Namespace: "default"},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: ptr.To(intstr.FromInt32(1)),
			Selector:     &metav1.LabelSelector{MatchLabels: labels},
		},
	}
	must(t, store.Create(ctx, pdb))
	// The local API has no disruption controller. Supply its observed status explicitly.
	pdb.Status = policyv1.PodDisruptionBudgetStatus{ObservedGeneration: pdb.Generation, DesiredHealthy: 1, ExpectedPods: 1}
	must(t, store.Status().Update(ctx, pdb))
	lost := api.Member{Slot: 1, Pod: d.Ref(pod), ContainerID: "original", Address: pod.Status.PodIP}
	row := api.ReplicaStatus{
		ReplicaBinding: api.ReplicaBinding{Size: 2, GroupKey: "a", Revision: "v1", LeaderPodName: "leader", LeaderPodUID: "leader"},
		RouteID:        "reduced", Admitted: []api.Member{{Pod: api.Ref{Name: "leader", UID: "leader"}, ContainerID: "leader"}},
		Pending: &api.Action{
			Kind: r.Replace, ID: "replace", StartedAt: metav1.NowMicro(),
			Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
		},
		Excluded: &lost,
	}
	group.Status.Replicas = []api.ReplicaStatus{row}
	must(t, store.Status().Update(ctx, group))
	replica := &r.Replica{EngineGroup: group, State: row}
	view := &r.Topology{Stable: true, Gated: true, Isolated: true, Target: r.Target{Recover: true, Endpoints: []r.Endpoint{
		{}, {Member: lost, IP: pod.Status.PodIP, Stamp: pod.Annotations[d.GateID], ResourceVersion: pod.ResourceVersion},
	}}}
	ops := &d.Operations{Client: store, Reader: store, Namespace: group.Namespace, Port: 8200}
	err := ops.Replace(ctx, replica, view)
	if !apierrors.IsTooManyRequests(err) || !apierrors.HasStatusCause(err, policyv1.DisruptionBudgetCause) {
		t.Fatalf("unhealthy Pod escaped the budget: %v", err)
	}
	t.Log("restrictive budget refused the unhealthy worker", err)
	key := client.ObjectKeyFromObject(pod)
	must(t, store.Get(ctx, key, pod))
	if pod.DeletionTimestamp != nil {
		t.Fatal("denied eviction started deletion")
	}
	pod.Annotations["updated"] = "true"
	must(t, store.Update(ctx, pod))
	must(t, store.Delete(ctx, pdb))
	if err := ops.Replace(ctx, replica, view); !apierrors.IsConflict(err) {
		t.Fatalf("stale version: %v", err)
	}
	must(t, store.Get(ctx, key, pod))
	view.Target.Endpoints[1].ResourceVersion = pod.ResourceVersion
	lost.Pod.UID = "different-uid"
	view.Target.Endpoints[1].Member = lost
	view.Target.Endpoints[1].Stamp = gate.Stamp(group.UID, "drain", lost.Pod.UID, false)
	if err := ops.Replace(ctx, replica, view); !apierrors.IsConflict(err) {
		t.Fatalf("stale UID: %v", err)
	}
	lost.Pod.UID = pod.UID
	view.Target.Endpoints[1].Member = lost
	view.Target.Endpoints[1].Stamp = pod.Annotations[d.GateID]
	must(t, ops.Replace(ctx, replica, view))
	if err := store.Get(ctx, key, pod); !apierrors.IsNotFound(err) && (err != nil || pod.DeletionTimestamp == nil) {
		t.Fatalf("permitted eviction failed: %v", err)
	}
	t.Log("stale resourceVersion and UID refused, fresh conditional eviction accepted")
}

type capacitySource struct {
	eg.Source
	eg.Operations
	client.Reader
	inventory r.Inventory
}

func (*capacitySource) Withdraw(context.Context, *r.Replica) (bool, error) {
	return true, nil
}

func (src *capacitySource) Load(ctx context.Context, key client.ObjectKey) (*api.EngineGroup, *r.Inventory, error) {
	group := &api.EngineGroup{}
	err := src.Get(ctx, key, group)
	return group, &src.inventory, err
}

func checkCapacity(t *testing.T, store client.Client) {
	t.Helper()
	ctx := t.Context()
	group := createGroup(t, store, "capacity")
	const leaders = 192
	src := &capacitySource{Reader: store, inventory: r.Inventory{Mode: api.Recover, Desired: leaders}}
	for index := range leaders {
		name := fmt.Sprintf("capacity-%03d", index)
		src.inventory.Leaders = append(src.inventory.Leaders, api.ReplicaBinding{
			GroupKey: name, LeaderPodName: name,
			LeaderPodUID: types.UID(name), GroupIndex: intstr.FromInt(index), Size: 32, Revision: "r1",
		})
	}
	rec := &eg.Reconciler{Source: src, Ops: src, Client: store, Reader: store, Namespace: group.Namespace}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)}
	_, err := rec.Reconcile(ctx, req)
	must(t, err)
	must(t, store.Get(ctx, req.NamespacedName, group))
	status := &group.Status
	count := len(status.Replicas)
	if count == 0 || count >= leaders || !meta.IsStatusConditionTrue(status.Conditions, "EnrollmentLimited") ||
		!meta.IsStatusConditionTrue(status.Conditions, "Blocked") || src.inventory.Unmanaged != leaders-count {
		t.Fatalf("absent or incorrect enrollment limit: %d rows, %+v", count, status.Conditions)
	}
	// An existing repair can still advance with a new, lexically earlier leader.
	row := &status.Replicas[0]
	fillCheckpoint(row)
	row.Retirement = nil
	row.GrowthClaim = ""
	row.Pending = &api.Action{
		Kind: r.Withdraw, ID: "withdraw", OfferID: row.RouteID,
		StartedAt: metav1.NowMicro(), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
	}
	must(t, store.Status().Update(ctx, group))
	first := src.inventory.Leaders[0]
	src.inventory.Leaders = append([]api.ReplicaBinding{{
		GroupKey: "a", LeaderPodName: "a", LeaderPodUID: "a", GroupIndex: intstr.FromInt(leaders), Size: 32, Revision: "r1",
	}}, src.inventory.Leaders...)
	_, err = rec.Reconcile(ctx, req)
	must(t, err)
	must(t, store.Get(ctx, req.NamespacedName, group))
	if len(status.Replicas) != count || status.Replicas[0].LeaderPodUID != first.LeaderPodUID ||
		status.Replicas[0].DrainID != "withdraw" || !meta.IsStatusConditionTrue(status.Conditions, "EnrollmentLimited") {
		t.Fatal("overflow displaced or blocked an existing repair")
	}
	t.Log("existing withdrawal completed under overflow")
	for i := range status.Replicas {
		status.Replicas[i] = api.ReplicaStatus{
			ReplicaBinding: status.Replicas[i].ReplicaBinding, Conditions: status.Replicas[i].Conditions,
		}
		fillCheckpoint(&status.Replicas[i])
	}
	body, err := json.Marshal(group)
	must(t, err)
	if len(body) > 1<<20 {
		t.Fatalf("reservation exceeded: %d", len(body))
	}
	must(t, store.Status().Update(ctx, group))
	must(t, store.Get(ctx, req.NamespacedName, group))
	if len(group.Status.Replicas) != count || len(group.Status.Replicas[0].Retirement.IsolatedPodUIDs) != 33 ||
		len(group.Status.Replicas[0].Pending.Joining) != 1 {
		t.Fatal("storage lost a retirement or growth identity")
	}
	t.Logf("%d of %d replicas admitted, %d unmanaged, %d bytes with concurrent growth and retirement",
		count, leaders, leaders-count, len(body))
}

func fillCheckpoint(row *api.ReplicaStatus) {
	uid := func(slot int32) types.UID { return types.UID(fmt.Sprintf("%064d", slot)) }
	actionID := strings.Repeat("x", 36)
	row.Retirement = &api.Retirement{ID: actionID}
	row.GrowthClaim = api.GrowthAdmitted
	row.RouteID = actionID
	row.MembershipEpoch = strings.Repeat("e", 128)
	row.RosterDigest = strings.Repeat("d", 64)
	now := metav1.NowMicro()
	row.IncidentDeadline = &now
	row.AttemptsRemaining = 6
	row.RouteProof = &api.RouteProof{StartedAt: now, ExpiresAt: metav1.NewMicroTime(now.Add(time.Minute))}
	row.LastCommandID = strings.Repeat("y", 36)
	row.Pending = &api.Action{
		Kind: r.Drain, ID: strings.Repeat("z", 36), Issued: true,
		StartedAt: metav1.NowMicro(), Deadline: metav1.NewMicroTime(time.Now().Add(time.Minute)),
	}
	for slot := int32(0); slot <= row.Size; slot++ {
		member := api.Member{
			Slot: slot, Pod: api.Ref{Name: strings.Repeat("n", 253), UID: uid(slot)},
			Address: strings.Repeat("a", 45), ContainerID: strings.Repeat("c", 256),
			Instance: strings.Repeat("i", 128), LauncherID: strings.Repeat("l", 128), RestartCount: 2147483647,
		}
		if slot == 0 {
			member.Pod = api.Ref{Name: row.LeaderPodName, UID: row.LeaderPodUID}
		}
		row.Retirement.IsolatedPodUIDs = append(row.Retirement.IsolatedPodUIDs, member.Pod.UID)
		switch slot {
		case row.Size:
			member.Slot--
			row.Pending.Joining = []api.Member{member}
		case row.Size - 1:
			row.Excluded = &member
		default:
			row.Admitted = append(row.Admitted, member)
		}
	}
}
