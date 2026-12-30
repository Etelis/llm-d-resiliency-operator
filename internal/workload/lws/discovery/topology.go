// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package discovery resolves owned LeaderWorkerSet collectives and guards individual Pod writes.
package discovery

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strconv"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	Prefix        = "leaderworkerset.sigs.k8s.io/"
	SetLabel      = Prefix + "name"
	KeyLabel      = Prefix + "group-key"
	IndexLabel    = Prefix + "worker-index"
	RevisionLabel = Prefix + "template-revision-hash"
	Ports         = "llm-d.ai/active-ports"
	GroupLabel    = Prefix + "group-index"
	ModeKey       = "iro.llm-d.ai/mode"
	ModelKey      = "iro.llm-d.ai/model"
	RoleKey       = "iro.llm-d.ai/role"
	ParentLabel   = "disaggregatedset.x-k8s.io/name"
	RoleLabel     = "disaggregatedset.x-k8s.io/role"
	SetVersion    = "leaderworkerset.x-k8s.io/v1"
)

var (
	ErrChanging  = errors.New("group ownership, layout or lifecycle is unsettled")
	ErrUnmanaged = errors.New("set is not enrolled")
	ParentGVK    = schema.GroupVersionKind{Group: "disaggregatedset.x-k8s.io", Version: "v1", Kind: "DisaggregatedSet"}
	SetGVK       = schema.GroupVersionKind{Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet"}
)

func Set() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(SetGVK)
	return obj
}

func Sets() *unstructured.UnstructuredList {
	result := &unstructured.UnstructuredList{}
	result.SetGroupVersionKind(SetGVK.GroupVersion().WithKind("LeaderWorkerSetList"))
	return result
}

func Ref(obj client.Object) api.Ref { return api.Ref{Name: obj.GetName(), UID: obj.GetUID()} }

func IsLeader(p *corev1.Pod) bool {
	return p.Labels[SetLabel] != "" && p.Labels[KeyLabel] != "" && p.Labels[RevisionLabel] != "" &&
		p.Labels[IndexLabel] == "0" && p.DeletionTimestamp == nil
}

func Size(set *unstructured.Unstructured) int32 {
	size, found, err := unstructured.NestedInt64(set.Object, "spec", "leaderWorkerTemplate", "size")
	if err != nil || !found || size < 1 || size > 256 {
		return 0
	}
	return int32(size)
}

func stable(set *unstructured.Unstructured, sts *appsv1.StatefulSet, leader *corev1.Pod) bool {
	wanted, found, err := unstructured.NestedInt64(set.Object, "spec", "replicas")
	if !found || err != nil || wanted < 1 || set.GetDeletionTimestamp() != nil {
		return false
	}
	for key, expected := range map[string]int64{
		"replicas":           wanted,
		"observedGeneration": set.GetGeneration(),
	} {
		value, ok, err := unstructured.NestedInt64(set.Object, "status", key)
		if err != nil || !ok || value != expected {
			return false
		}
	}
	updated, ok, err := unstructured.NestedInt64(set.Object, "status", "updatedReplicas")
	if err != nil || !ok || updated < 1 || updated > wanted {
		return false
	}
	if updated == wanted {
		return true
	}
	// A standalone LWS can wait for this replica to become Ready before
	// updating the next one. Only the target StatefulSet revision may proceed.
	return metav1.GetControllerOf(set) == nil && sts != nil && sts.Spec.Replicas != nil &&
		int64(*sts.Spec.Replicas) == wanted && sts.Generation > 0 && sts.Status.ObservedGeneration == sts.Generation &&
		sts.Status.UpdateRevision != "" && leader.Labels[appsv1.StatefulSetRevisionLabel] == sts.Status.UpdateRevision &&
		leader.Labels[RevisionLabel] == sts.Spec.Template.Labels[RevisionLabel]
}

func owns(child client.Object, kind, version string, owner api.Ref) bool {
	ref := metav1.GetControllerOf(child)
	return ref != nil && ref.Kind == kind && ref.APIVersion == version && ref.UID == owner.UID && ref.Name == owner.Name
}

func parent(ctx context.Context, reader client.Reader, obj, owner client.Object, kind string) error {
	ref := metav1.GetControllerOf(obj)
	if ref == nil || ref.Kind != kind || ref.APIVersion != "apps/v1" {
		return ErrChanging
	}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: obj.GetNamespace(), Name: ref.Name}, owner); err != nil {
		return err
	}
	if owner.GetUID() != ref.UID || owner.GetDeletionTimestamp() != nil {
		return ErrChanging
	}
	return nil
}

func leaderOwner(ctx context.Context, reader client.Reader, pod *corev1.Pod,
	set *unstructured.Unstructured,
) (*appsv1.StatefulSet, error) {
	if !IsLeader(pod) || pod.Labels[SetLabel] != set.GetName() || set.GetDeletionTimestamp() != nil {
		return nil, ErrChanging
	}
	var source client.Object
	var sts *appsv1.StatefulSet
	if ref := metav1.GetControllerOf(pod); ref != nil && ref.Kind == "ReplicaSet" {
		rs := &appsv1.ReplicaSet{}
		if err := parent(ctx, reader, pod, rs, "ReplicaSet"); err != nil {
			return nil, err
		}
		source = &appsv1.Deployment{}
		if err := parent(ctx, reader, rs, source, "Deployment"); err != nil {
			return nil, err
		}
	} else {
		sts = &appsv1.StatefulSet{}
		source = sts
		if err := parent(ctx, reader, pod, source, "StatefulSet"); err != nil {
			return nil, err
		}
	}
	if !owns(source, SetGVK.Kind, SetVersion, Ref(set)) {
		return nil, ErrChanging
	}
	return sts, nil
}

// inspectPod reports the process behind one slot. An endpoint without an IP
// cannot serve, and one without a container ID proves nothing about its engine.
func inspectPod(pod *corev1.Pod, slot int32, container string, old *api.Member) (r.Endpoint, error) {
	ports, set := pod.Annotations[Ports]
	ep := r.Endpoint{
		Member: api.Member{Slot: slot, Pod: Ref(pod)}, ResourceVersion: pod.ResourceVersion, Ports: ports, PortsSet: set,
	}
	if pod.Spec.HostNetwork {
		return r.Endpoint{}, ErrChanging
	}
	i := slices.IndexFunc(pod.Status.ContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == container })
	if i < 0 {
		return ep, nil
	}
	status := &pod.Status.ContainerStatuses[i]
	// A running successor must be visible to withdraw an inherited offer.
	// Its predecessor's LastTerminationState is not a fault of the new process.
	if status.State.Running == nil && old != nil && old.Pod == ep.Member.Pod && exited(status, old.ContainerID) {
		ep.Member = *old
		ep.Member.Port = 0
		ep.Terminal = true
		return ep, nil
	}
	if status.ContainerID == "" || status.State.Running == nil {
		return ep, nil
	}
	ep.Member.ContainerID, ep.Member.RestartCount = status.ContainerID, status.RestartCount
	if !routable(pod.Status.PodIP) {
		return ep, nil
	}
	ep.Member.Address = pod.Status.PodIP
	if pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil {
		ep.IP = pod.Status.PodIP
	}
	return ep, nil
}

func routable(address string) bool {
	ip, err := netip.ParseAddr(address)
	return err == nil && ip.IsGlobalUnicast()
}

// exited requires the kubelet's record of this exact container. A restart
// count, a Pod phase or a deletion timestamp alone is insufficient.
func exited(status *corev1.ContainerStatus, id string) bool {
	return slices.ContainsFunc([]*corev1.ContainerStateTerminated{
		status.State.Terminated, status.LastTerminationState.Terminated,
	}, func(exit *corev1.ContainerStateTerminated) bool {
		return id != "" && exit != nil && exit.ContainerID == id && !exit.FinishedAt.IsZero() &&
			exit.Reason != "ContainerStatusUnknown"
	})
}

func recorded(status *api.ReplicaStatus, slot int32) *api.Member {
	if m := status.Excluded; m != nil && m.Slot == slot {
		return m
	}
	for i := range status.Admitted {
		if status.Admitted[i].Slot == slot {
			return &status.Admitted[i]
		}
	}
	return nil
}

func validWorker(ctx context.Context, reader client.Reader, pod *corev1.Pod, spec *api.ReplicaBinding) error {
	sts := &appsv1.StatefulSet{}
	if err := parent(ctx, reader, pod, sts, "StatefulSet"); err != nil {
		return err
	}
	if !owns(sts, "Pod", "v1", api.Ref{Name: spec.LeaderPodName, UID: spec.LeaderPodUID}) ||
		pod.Annotations[Prefix+"leader-name"] != spec.LeaderPodName {
		return ErrChanging
	}
	return nil
}

func Parent() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ParentGVK)
	return obj
}

type Source struct {
	Client         client.Client
	Reader         client.Reader
	Namespace      string
	Container      string
	StandaloneOnly bool
}

type binding struct {
	policy         r.DrainPolicy
	owner          metav1.OwnerReference
	model          string
	role           string
	mode           string
	parentObserved bool
}

func owner(obj *unstructured.Unstructured) metav1.OwnerReference {
	return metav1.OwnerReference{
		Kind: obj.GetKind(), APIVersion: obj.GetAPIVersion(), UID: obj.GetUID(), Name: obj.GetName(),
		Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(false),
	}
}

func hasRole(parent *unstructured.Unstructured, name string) bool {
	roles, _, err := unstructured.NestedSlice(parent.Object, "spec", "roles")
	if err != nil || name == "" {
		return false
	}
	for _, item := range roles {
		role, ok := item.(map[string]any)
		if ok && role["name"] == name {
			return true
		}
	}
	return false
}

func (src *Source) resolve(ctx context.Context, set *unstructured.Unstructured) (binding, error) {
	if set.GetNamespace() != src.Namespace || set.GetUID() == "" || set.GetDeletionTimestamp() != nil {
		return binding{}, ErrChanging
	}
	obj := set
	parentObserved := true
	labels := set.GetLabels()
	role := set.GetAnnotations()[RoleKey]
	ref := metav1.GetControllerOf(set)
	if ref != nil && src.StandaloneOnly && ref.Kind == ParentGVK.Kind {
		return binding{}, ErrChanging
	}
	if ref != nil {
		if ref.Kind != ParentGVK.Kind || ref.APIVersion != ParentGVK.GroupVersion().String() || ref.Name != labels[ParentLabel] {
			return binding{}, ErrUnmanaged
		}
		obj = Parent()
		if err := src.Reader.Get(ctx, client.ObjectKey{Namespace: src.Namespace, Name: ref.Name}, obj); err != nil {
			return binding{}, err
		}
		role = labels[RoleLabel]
		if obj.GetUID() != ref.UID || ref.UID == "" || obj.GetDeletionTimestamp() != nil || !hasRole(obj, role) {
			return binding{}, ErrChanging
		}
		generation, found, err := unstructured.NestedInt64(obj.Object, "status", "observedGeneration")
		parentObserved = err == nil && found && generation == obj.GetGeneration()
	} else if labels[ParentLabel] != "" || labels[RoleLabel] != "" || role == "" {
		return binding{}, ErrUnmanaged
	}
	mode, enrolled := obj.GetAnnotations()[ModeKey]
	if !enrolled {
		return binding{}, ErrUnmanaged
	}
	if mode != api.Recover && mode != api.Observe {
		return binding{}, ErrChanging
	}
	if role != "decode" {
		mode = api.Observe
	}
	model := obj.GetAnnotations()[ModelKey]
	if len(model) > 256 {
		return binding{}, ErrChanging
	}
	return binding{
		policy: drainPolicy(set, obj, role), owner: owner(obj),
		role: role, mode: mode, model: model, parentObserved: parentObserved,
	}, nil
}

func indexOf(set *unstructured.Unstructured, pod *corev1.Pod) (intstr.IntOrString, error) {
	raw := pod.Labels[GroupLabel]
	kind, _, err := unstructured.NestedString(set.Object, "spec", "groupIdentity")
	if err != nil || raw == "" {
		return intstr.IntOrString{}, ErrChanging
	}
	if kind == "Hash" && raw == pod.Labels[KeyLabel] {
		return intstr.FromString(raw), nil
	}
	ordinal, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || ordinal < 0 || strconv.FormatInt(ordinal, 10) != raw || kind != "" && kind != "Ordinal" {
		return intstr.IntOrString{}, ErrChanging
	}
	return intstr.FromInt32(int32(ordinal)), nil
}

func (src *Source) identity(ctx context.Context, set *unstructured.Unstructured,
	pod *corev1.Pod,
) (api.ReplicaBinding, *appsv1.StatefulSet, error) {
	sts, err := leaderOwner(ctx, src.Reader, pod, set)
	if err != nil {
		return api.ReplicaBinding{}, nil, err
	}
	index, err := indexOf(set, pod)
	if err != nil || pod.UID == "" || Size(set) == 0 || pod.Namespace != src.Namespace {
		return api.ReplicaBinding{}, nil, ErrChanging
	}
	return api.ReplicaBinding{
		LeaderPodName: pod.Name, LeaderPodUID: pod.UID,
		GroupIndex: index, GroupKey: pod.Labels[KeyLabel], Revision: pod.Labels[RevisionLabel], Size: Size(set),
	}, sts, nil
}

func closedTemplate(set *unstructured.Unstructured) bool {
	for _, key := range []string{"workerTemplate", "leaderTemplate"} {
		tmpl, found, err := unstructured.NestedMap(set.Object, "spec", "leaderWorkerTemplate", key)
		if err != nil || !found && key == "workerTemplate" {
			return false
		}
		if !found {
			continue
		}
		annotations, _, err := unstructured.NestedStringMap(tmpl, "metadata", "annotations")
		ports, has := annotations[Ports]
		if err != nil || !has || ports != "" {
			return false
		}
	}
	return true
}

func (src *Source) Inspect(ctx context.Context, group *r.Replica) (*r.Topology, error) {
	spec := &group.State.ReplicaBinding
	if group.Namespace != src.Namespace || group.UID == "" || group.DeletionTimestamp != nil || spec.Size < 1 || spec.Size > 256 ||
		!owns(group, SetGVK.Kind, SetVersion, group.Spec.LWS) ||
		group.Name != group.Spec.LWS.Name || !slices.Contains(group.Finalizers, api.Finalizer) {
		return nil, ErrChanging
	}
	set := Set()
	if err := src.Reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: group.Spec.LWS.Name}, set); err != nil {
		return nil, err
	}
	scope, err := src.resolve(ctx, set)
	if err != nil {
		return nil, err
	}
	if scope.spec(set) != group.Spec || Size(set) != spec.Size {
		return nil, ErrChanging
	}
	restart, _, err := unstructured.NestedString(set.Object, "spec", "leaderWorkerTemplate", "restartPolicy")
	if err != nil {
		return nil, err
	}
	pods := &corev1.PodList{}
	if err := src.Reader.List(ctx, pods, client.InNamespace(group.Namespace), client.MatchingLabels{
		SetLabel: group.Spec.LWS.Name, KeyLabel: spec.GroupKey,
	}); err != nil {
		return nil, err
	}
	if len(pods.Items) > int(spec.Size) {
		return nil, ErrChanging
	}
	topology := &r.Topology{
		Policy: scope.policy, Owner: scope.owner, Mode: scope.mode, Isolated: restart == "None",
		Target: r.Target{
			Engine: set.GetAnnotations()[r.EngineAnnotation], Endpoints: make([]r.Endpoint, spec.Size), Model: scope.model,
			Recover: scope.mode == api.Recover && restart == "None" && group.Spec.Role == "decode" && closedTemplate(set),
		},
	}
	if a := group.State.Pending; a != nil && a.Issued {
		topology.Target.LookupID = a.ID
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		index, err := strconv.ParseInt(pod.Labels[IndexLabel], 10, 32)
		if err != nil || index < 0 || index >= int64(spec.Size) || topology.Target.Endpoints[index].Member.Pod.UID != "" ||
			pod.Labels[IndexLabel] != strconv.FormatInt(index, 10) || pod.Labels[GroupLabel] != spec.GroupIndex.String() ||
			pod.Labels[RevisionLabel] != spec.Revision || pod.UID == "" || pod.ResourceVersion == "" {
			return nil, ErrChanging
		}
		if index == 0 {
			actual, sts, err := src.identity(ctx, set, pod)
			if err != nil {
				return nil, err
			}
			if actual != *spec || pod.Annotations[Prefix+"group-recreate-pending"] != "" ||
				pod.Annotations[Prefix+"group-restart-budget-exhausted"] != "" {
				return nil, ErrChanging
			}
			topology.Stable = scope.parentObserved && stable(set, sts, pod)
		} else if err := validWorker(ctx, src.Reader, pod, spec); err != nil {
			return nil, err
		}
		slot := int32(index)
		old := recorded(&group.State, slot)
		ep, err := inspectPod(pod, slot, src.Container, old)
		if err != nil {
			return nil, err
		}
		// Without the annotation the picker serves every pool port. An open
		// port on a Pod that was never admitted belongs to another writer.
		if !ep.PortsSet || ep.Ports != "" && (old == nil || old.Pod != ep.Member.Pod) {
			topology.Target.Recover = false
		}
		topology.Target.Endpoints[index] = ep
	}
	for i := range spec.Size {
		ep := &topology.Target.Endpoints[i]
		if ep.Member.Pod.UID != "" {
			continue
		}
		missing := recorded(&group.State, i)
		if i == 0 || missing == nil || missing.Pod.Name == "" || missing.Pod.UID == "" {
			return nil, ErrChanging
		}
		existing := &corev1.Pod{}
		err := src.Reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: missing.Pod.Name}, existing)
		if err == nil {
			return nil, ErrChanging
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		ep.Member.Slot = i
		ep.Absent = true
	}
	return topology, nil
}
