// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func owner(obj client.Object, kind, version string) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		Kind: kind, APIVersion: version, Name: obj.GetName(), UID: obj.GetUID(),
		Controller: ptr.To(true),
	}}
}

func managed(obj *unstructured.Unstructured, name, uid string) {
	obj.SetName(name)
	obj.SetNamespace("serving")
	obj.SetUID(types.UID(uid))
	obj.SetGeneration(2)
	obj.Object["status"] = map[string]any{"observedGeneration": int64(2), "replicas": int64(2), "updatedReplicas": int64(2)}
}

//nolint:gocritic // Return the controller, parent and set used by the fixture.
func setup(t *testing.T) (*fixture, *unstructured.Unstructured, *unstructured.Unstructured) {
	t.Helper()
	parent, set := d.Parent(), d.Set()
	managed(parent, "deepseek", "model")
	managed(set, "deepseek-decode", "lws")
	parent.SetAnnotations(map[string]string{d.ModeKey: api.Recover, d.ModelKey: "model"})
	parent.Object["spec"] = map[string]any{"roles": []any{map[string]any{"name": "decode"}}}
	set.SetOwnerReferences(owner(parent, "DisaggregatedSet", d.ParentGVK.GroupVersion().String()))
	set.SetLabels(map[string]string{d.ParentLabel: parent.GetName(), d.RoleLabel: "decode"})
	set.Object["spec"] = map[string]any{"replicas": int64(2), "leaderWorkerTemplate": map[string]any{
		"size":           int64(2),
		"restartPolicy":  "None",
		"workerTemplate": map[string]any{"metadata": map[string]any{"annotations": map[string]any{d.Ports: ""}}},
	}}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name: set.GetName(), Namespace: "serving", UID: "leaders",
		OwnerReferences: owner(set, "LeaderWorkerSet", d.SetVersion),
	}}
	scheme := runtime.NewScheme()
	for _, fn := range []func(*runtime.Scheme) error{
		api.AddToScheme, corev1.AddToScheme, appsv1.AddToScheme, autoscaling.AddToScheme,
	} {
		if err := fn(scheme); err != nil {
			t.Fatal(err)
		}
	}
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjects(parent, set, sts).
		WithStatusSubresource(&api.LWSRecovery{}).
		WithInterceptorFuncs(interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch,
			obj client.Object, opts ...client.CreateOption,
		) error {
			if obj.GetUID() == "" {
				obj.SetUID(types.UID("uid-" + obj.GetName()))
			}
			return c.Create(ctx, obj, opts...)
		}}).Build()
	source := fixture{Client: store, LWS: d.LWS{Reader: store, Namespace: "serving", Container: "engine"}}
	return &source, parent, set
}

func leader(index int) *corev1.Pod {
	name := "deepseek-decode-" + strconv.Itoa(index)
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, UID: types.UID(name), Namespace: "serving",
			Labels: map[string]string{
				d.SetLabel:   "deepseek-decode",
				d.IndexLabel: "0", d.KeyLabel: "k-" + name, d.GroupLabel: strconv.Itoa(index),
				d.RevisionLabel: "v2",
			}, Annotations: map[string]string{d.Ports: ""},
			OwnerReferences: []metav1.OwnerReference{{
				Kind: "StatefulSet", APIVersion: "apps/v1", Name: "deepseek-decode",
				UID: "leaders", Controller: ptr.To(true),
			}},
		},
		Status: corev1.PodStatus{
			PodIP: fmt.Sprintf("10.1.1.%d", index+1), Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "engine", ContainerID: name,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

func discover(t *testing.T, src *fixture, set *unstructured.Unstructured) []r.Replica {
	t.Helper()
	rec := &enginegroup.Reconciler{Reader: src.Reader, Client: src.Client, Discovery: src}
	group, inv, err := rec.Bind(t.Context(), client.ObjectKeyFromObject(set))
	must(t, err)
	if inv == nil {
		return nil
	}
	rows := make([]r.Replica, len(inv.Leaders))
	for i := range inv.Leaders {
		rows[i] = r.Replica{LWSRecovery: group, State: api.ReplicaStatus{ReplicaBinding: inv.Leaders[i]}}
	}
	return rows
}

func TestScaleOutAndIn(t *testing.T) {
	t.Parallel()
	src, _, set := setup(t)
	ctx := t.Context()
	rec := &enginegroup.Reconciler{
		Discovery:  src,
		Disruption: src.policy(), Client: src.Client, Reader: src.Reader, Namespace: src.Namespace,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(set)}
	var uid types.UID
	var count int
	for _, desired := range []int{0, 1, 4, 1, 0, 2} {
		must(t, src.Client.Get(ctx, req.NamespacedName, set))
		must(t, unstructured.SetNestedField(set.Object, int64(desired), "spec", "replicas"))
		must(t, src.Client.Update(ctx, set))
		for i := count; i < desired; i++ {
			must(t, src.Client.Create(ctx, leader(i)))
		}
		for i := desired; i < count; i++ {
			must(t, src.Client.Delete(ctx, leader(i)))
		}
		count = desired
		_, err := rec.Reconcile(ctx, req)
		must(t, err)
		list := &api.LWSRecoveryList{}
		must(t, src.Reader.List(ctx, list))
		if len(list.Items) != 1 {
			t.Fatalf("%d replicas -> %d LWSRecoveries", desired, len(list.Items))
		}
		group := &list.Items[0]
		if uid == "" {
			uid = group.UID
		}
		if group.UID != uid || group.Name != set.GetName() || group.Spec.Role != "decode" || group.Spec.Set.UID != "model" ||
			group.Spec.LWS.UID != set.GetUID() || len(group.Status.Replicas) != desired || int(group.Status.ObservedReplicas) != desired {
			t.Fatalf("wrong binding for %d replicas: %+v", desired, group)
		}
		if desired == 0 && group.Status.Conditions[0].Reason != "ScaledToZero" {
			t.Fatal("zero replicas should keep a dormant group")
		}
		for i, st := range group.Status.Replicas {
			if st.LeaderPodUID != leader(i).UID {
				t.Fatal("stale leader", st)
			}
		}
		version := group.ResourceVersion
		_, err = rec.Reconcile(ctx, req)
		must(t, err)
		must(t, src.Reader.Get(ctx, req.NamespacedName, group))
		if group.ResourceVersion != version {
			t.Fatal("unchanged status was rewritten")
		}
	}
}

func TestAuthorityAndReplacement(t *testing.T) {
	t.Parallel()
	rec, parent, set := setup(t)
	ctx := t.Context()
	lead := leader(0)
	worker := leader(0)
	worker.Name += "-1"
	worker.UID = "worker"
	worker.Labels[d.IndexLabel] = "1"
	worker.Status.PodIP = "10.1.1.7"
	worker.Annotations[d.Prefix+"leader-name"] = lead.Name
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name: lead.Name, UID: "workers", Namespace: "serving",
		OwnerReferences: owner(lead, "Pod", "v1"),
	}}
	worker.OwnerReferences = owner(sts, "StatefulSet", "apps/v1")
	for _, obj := range []client.Object{lead, sts, worker} {
		if err := rec.Client.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	groups := discover(t, rec, set)
	if len(groups) != 1 {
		t.Fatal("one leader expected")
	}
	topology, err := rec.Replica(ctx, &groups[0])
	if err != nil || !topology.Isolated || !topology.Target.Recover || !topology.Stable ||
		topology.Target.Endpoints[1].Member.Pod.UID != "worker" {
		t.Fatalf("%+v %v", topology, err)
	}
	if err := rec.Client.Get(ctx, client.ObjectKeyFromObject(parent), parent); err != nil {
		t.Fatal(err)
	}
	before := groups[0].UID
	for _, test := range []struct {
		mode, model string
	}{
		{"recover", "model"},
		{api.Recover, "probe-alias"},
		{api.Observe, "probe-alias"},
	} {
		parent.SetAnnotations(map[string]string{d.ModeKey: test.mode, d.ModelKey: test.model})
		must(t, rec.Client.Update(ctx, parent))
		view, err := rec.Replica(ctx, &groups[0])
		if test.mode == "recover" {
			if err == nil {
				t.Fatal("invalid mode accepted")
			}
		} else if err != nil || view.Target.Recover != (test.mode == api.Recover) ||
			view.Target.Model != test.model || view.Target.Same(&topology.Target) {
			t.Fatalf("owner update did not invalidate old recovery inputs: %v", err)
		}
		nextGroups := discover(t, rec, set)
		if test.mode == "recover" {
			if len(nextGroups) != 0 {
				t.Fatal("invalid enrollment accepted")
			}
			continue
		}
		groups = nextGroups
		if len(groups) != 1 || groups[0].UID != before || groups[0].DeletionTimestamp != nil {
			t.Fatal("annotation change retired or rewrote the replica binding")
		}
	}
	if err := rec.Client.Delete(ctx, lead); err != nil {
		t.Fatal(err)
	}
	next := leader(0)
	next.UID = "replacement"
	if err := rec.Client.Create(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Replica(ctx, &groups[0]); err == nil {
		t.Fatal("name reuse authorized")
	}
	groups = discover(t, rec, set)
	if len(groups) != 1 || groups[0].UID != before || groups[0].State.LeaderPodUID != next.UID {
		t.Fatal("replaced leader inherited a checkpoint")
	}
}

func TestSpoofedOwnership(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"parent", "role", "leader", "namespace", "worker"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			rec, _, set := setup(t)
			lead := leader(0)
			if err := rec.Client.Get(t.Context(), client.ObjectKeyFromObject(set), set); err != nil {
				t.Fatal(err)
			}
			switch change {
			case "parent":
				refs := set.GetOwnerReferences()
				refs[0].UID = "stale"
				set.SetOwnerReferences(refs)
			case "role":
				set.SetLabels(map[string]string{d.ParentLabel: "deepseek", d.RoleLabel: "unknown"})
			case "leader":
				lead.OwnerReferences[0].UID = "old"
			case "namespace":
				lead.Namespace = "elsewhere"
			case "worker":
				lead.Labels[d.IndexLabel] = "1"
			}
			if err := rec.Client.Update(t.Context(), set); err != nil {
				t.Fatal(err)
			}
			if err := rec.Client.Create(t.Context(), lead); err != nil {
				t.Fatal(err)
			}
			if groups := discover(t, rec, set); len(groups) != 0 {
				t.Fatal("forged binding accepted")
			}
		})
	}
}

func TestStandaloneHashAndPrefill(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"decode", "prefill"} {
		t.Run(role, func(t *testing.T) {
			t.Parallel()
			rec, _, set := setup(t)
			store := rec.Client
			ctx := t.Context()
			must(t, store.Get(ctx, client.ObjectKeyFromObject(set), set))
			set.SetOwnerReferences(nil)
			set.SetLabels(nil)
			set.SetAnnotations(map[string]string{d.ModeKey: api.Recover, d.RoleKey: role, d.ModelKey: "model"})
			must(t, unstructured.SetNestedField(set.Object, "Hash", "spec", "groupIdentity"))
			must(t, unstructured.SetNestedField(set.Object, int64(1), "spec", "leaderWorkerTemplate", "size"))
			must(t, store.Update(ctx, set))
			deploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
				Name: "hash", Namespace: "serving", UID: "deployment",
				OwnerReferences: owner(set, "LeaderWorkerSet", d.SetVersion),
			}}
			replicas := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
				Name: "hash-rs", Namespace: "serving", UID: "hash-rs",
				OwnerReferences: owner(deploy, "Deployment", "apps/v1"),
			}}
			pod := leader(0)
			pod.Labels[d.GroupLabel] = pod.Labels[d.KeyLabel]
			pod.OwnerReferences = owner(replicas, "ReplicaSet", "apps/v1")
			for _, obj := range []client.Object{deploy, replicas, pod} {
				must(t, store.Create(ctx, obj))
			}
			groups := discover(t, rec, set)
			if len(groups) != 1 || groups[0].State.GroupIndex.String() != pod.Labels[d.GroupLabel] ||
				groups[0].Spec.Set != groups[0].Spec.LWS || groups[0].Spec.Role != role {
				t.Fatal("wrong standalone hash group")
			}
			view, err := rec.Replica(ctx, &groups[0])
			must(t, err)
			if (view.Mode == api.Recover) != (role == "decode") {
				t.Fatal("wrong mode for role", role)
			}
			must(t, unstructured.SetNestedField(set.Object, int64(1), "status", "updatedReplicas"))
			must(t, store.Update(ctx, set))
			partial, err := rec.Replica(ctx, &groups[0])
			must(t, err)
			if partial.Stable {
				t.Fatal("Deployment-backed leader advanced before the full revision")
			}
		})
	}
}

func TestNoParentWatchNeverUsesStandaloneBudget(t *testing.T) {
	t.Parallel()
	rec, _, set := setup(t)
	rec.StandaloneOnly = true
	must(t, rec.Client.Create(t.Context(), leader(0)))
	if groups := discover(t, rec, set); len(groups) != 0 {
		t.Fatal("unexpected fallback to standalone")
	}
}

type fixture struct {
	d.LWS
	Client client.Client
}

func (src *fixture) policy() *d.DisruptionPolicy {
	return &d.DisruptionPolicy{Reader: src.Reader, Namespace: src.Namespace}
}

func TestLWSBindingLifecycle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	src, parent, set := setup(t)
	key := client.ObjectKeyFromObject(set)
	rec := &enginegroup.Reconciler{Reader: src.Reader, Client: src.Client, Discovery: src}
	obs, err := src.Set(ctx, key)
	must(t, err)
	list := &api.LWSRecoveryList{}
	must(t, src.Reader.List(ctx, list))
	if obs.State != r.LWSReady || len(list.Items) != 0 {
		t.Fatal("discovery should only report enrollment")
	}
	group, inv, err := rec.Bind(ctx, key)
	must(t, err)
	if group == nil || !r.Bound(group) || inv == nil || ptr.Deref(group.OwnerReferences[0].BlockOwnerDeletion, true) {
		t.Fatal("expected a nonblocking LWS owner and finalizer even before leaders exist")
	}
	must(t, src.Client.Delete(ctx, parent))
	held, inv, err := rec.Bind(ctx, key)
	must(t, err)
	if held == nil || held.UID != group.UID || inv != nil || held.DeletionTimestamp != nil {
		t.Fatal("missing parent must hold, not retire")
	}
	must(t, src.Client.Delete(ctx, set))
	set.SetUID("replacement")
	set.SetResourceVersion("")
	must(t, src.Client.Create(ctx, set))
	_, _, err = rec.Bind(ctx, key)
	must(t, err)
	must(t, src.Reader.Get(ctx, key, group))
	if group.DeletionTimestamp == nil || group.Spec.LWS.UID == set.GetUID() {
		t.Fatal("old binding survived LWS name reuse")
	}
	rec.Discovery = nil
	retiring, inv, err := rec.Bind(ctx, key)
	must(t, err)
	if retiring == nil || retiring.UID != group.UID || inv != nil {
		t.Fatal("finalization must proceed without discovery")
	}
}

func TestRefuseForeignRecovery(t *testing.T) {
	t.Parallel()
	src, _, set := setup(t)
	key := client.ObjectKeyFromObject(set)
	ctx := t.Context()
	foreign := &api.LWSRecovery{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Finalizers: []string{api.Finalizer}},
		Spec:       api.GroupSpec{LWS: d.Ref(set)},
	}
	must(t, src.Client.Create(ctx, foreign))
	rec := &enginegroup.Reconciler{Reader: src.Reader, Client: src.Client, Discovery: src}
	if _, _, err := rec.Bind(ctx, key); err == nil {
		t.Fatal("adopted foreign recovery object")
	}
	must(t, src.Reader.Get(ctx, key, foreign))
	if foreign.DeletionTimestamp != nil {
		t.Fatal("deleted foreign recovery object")
	}
}
