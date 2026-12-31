// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Operations changes the membership metadata of individual Pods. A closed
// port stops new picks once the picker sees it. It cannot show that the
// engine is idle or that the picker has observed the change.
type Operations struct {
	client.Client
	Reader    client.Reader
	Namespace string
}

var ErrUnsafe = errors.New("unverified Pod operation")

func (ops *Operations) guard(ctx context.Context, group *r.Replica, inherited *api.Member) error {
	action := group.State.Pending
	if group.UID == "" || group.ResourceVersion == "" || group.Namespace != ops.Namespace ||
		inherited == nil && (action == nil || action.ID == "" || !action.Issued) {
		return ErrUnsafe
	}
	current := &api.LWSRecovery{}
	if err := ops.Reader.Get(ctx, client.ObjectKeyFromObject(group), current); err != nil {
		return err
	}
	if current.UID != group.UID || current.ResourceVersion != group.ResourceVersion {
		return ErrChanging
	}
	if inherited != nil {
		// The recorded publication itself authorizes its conditional close.
		// Never replace an unrelated in-flight action with a synthetic one.
		for i := range current.Status.Replicas {
			st := &current.Status.Replicas[i]
			if st.ReplicaBinding == group.State.ReplicaBinding && st.Retirement == nil &&
				current.DeletionTimestamp == nil && st.Engine == group.State.Engine && st.Model == group.State.Model {
				if member := recorded(st, inherited.Slot); member != nil && *member == *inherited {
					return nil
				}
			}
		}
		return ErrChanging
	}
	return nil
}

func (ops *Operations) patch(ctx context.Context, group *r.Replica, ep *r.Endpoint, ports string,
	inherited *api.Member,
) error {
	if ep.ResourceVersion == "" || ep.Member.Pod.UID == "" || ep.Member.Pod.Name == "" || !ep.PortsSet {
		return ErrUnsafe
	}
	data, err := json.Marshal([]map[string]string{
		{"op": "test", "path": "/metadata/uid", "value": string(ep.Member.Pod.UID)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": ep.ResourceVersion},
		{"op": "test", "path": "/metadata/annotations/llm-d.ai~1active-ports", "value": ep.Ports},
		{"op": "replace", "path": "/metadata/annotations/llm-d.ai~1active-ports", "value": ports},
	})
	if err != nil {
		return err
	}
	if err := ops.guard(ctx, group, inherited); err != nil {
		return err
	}
	obj := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: ep.Member.Pod.Name, Namespace: ops.Namespace}}
	return ops.Patch(ctx, obj, client.RawPatch(types.JSONPatchType, data))
}

// portValue is explicit for a closed Pod. An absent annotation serves every port.
func portValue(member *api.Member) string {
	if member.Port == 0 {
		return ""
	}
	return strconv.Itoa(int(member.Port))
}

func matches(member *api.Member, ep *r.Endpoint) bool {
	expected := *member
	expected.Port = 0
	return expected == ep.Member && member.ContainerID != ""
}

// roster indexes the admitted members by slot and rejects any overlap.
func roster(status *api.ReplicaStatus, endpoints []r.Endpoint) ([]*api.Member, error) {
	slots := make([]*api.Member, len(endpoints))
	for i := range status.Admitted {
		m := &status.Admitted[i]
		if m.Slot < 0 || int(m.Slot) >= len(slots) || slots[m.Slot] != nil || m.Pod.UID == "" || m.Port < 0 || m.Port > 65535 {
			return nil, ErrUnsafe
		}
		slots[m.Slot] = m
	}
	if lost := status.Excluded; lost != nil &&
		(lost.Slot < 1 || int(lost.Slot) >= len(slots) || slots[lost.Slot] != nil || lost.Pod.UID == "") {
		return nil, ErrUnsafe
	}
	if len(status.Admitted) == 0 || slots[0] == nil {
		return nil, ErrUnsafe
	}
	for i := range endpoints {
		if int(endpoints[i].Member.Slot) != i {
			return nil, ErrUnsafe
		}
	}
	return slots, nil
}

func authorized(group *r.Replica, view *r.Topology, kind string) bool {
	action := group.State.Pending
	return action != nil && action.Kind == kind && action.ID != "" && action.Issued && group.DeletionTimestamp == nil &&
		view.Isolated && view.Stable && view.Target.Recover
}

// Route advertises the admitted members on their recorded ports. It changes
// at most one Pod per fresh topology and closes ports before opening any.
// Success means that topology already carried the whole membership.
// With advertise=false it can only close one inherited offer after a restart.
func (ops *Operations) Route(ctx context.Context, group *r.Replica, view *r.Topology, advertise bool) (bool, error) {
	if !advertise {
		member := r.InheritedOffer(&group.State, &view.Target)
		if member == nil || view.Mode != api.Recover || !view.Target.Recover || !view.Isolated ||
			view.Owner.UID != group.Spec.Set.UID || group.Spec.Set.UID == "" || group.DeletionTimestamp != nil {
			return false, ErrUnsafe
		}
		return false, ops.patch(ctx, group, &view.Target.Endpoints[member.Slot], "", member)
	}
	if !authorized(group, view, r.Publish) {
		return false, ErrUnsafe
	}
	endpoints := view.Target.Endpoints
	members, err := roster(&group.State, endpoints)
	if err != nil {
		return false, err
	}
	changed := false
	for i := range endpoints {
		ep, member := &endpoints[i], members[i]
		if member != nil && matches(member, ep) && ep.IP != "" {
			continue
		}
		changed = changed || member != nil
		if ep.Absent || ep.PortsSet && ep.Ports == "" {
			continue
		}
		if member == nil {
			member = group.State.Excluded
		}
		// A restart keeps the Pod and its annotation, so the port recorded for
		// the old process is closed. Another UID or value is a different offer.
		if member == nil || member.Slot != ep.Member.Slot || member.Pod != ep.Member.Pod ||
			!ep.PortsSet || ep.Ports != portValue(member) {
			return false, r.ErrOfferChanged
		}
		return false, ops.patch(ctx, group, ep, "", nil)
	}
	if changed {
		return false, ErrChanging
	}
	for i := range endpoints {
		ep, member := &endpoints[i], members[i]
		if member == nil {
			continue
		}
		desired := portValue(member)
		switch {
		case !ep.PortsSet || ep.Ports != desired && ep.Ports != "":
			return false, r.ErrOfferChanged
		case ep.Ports != desired:
			return false, ops.patch(ctx, group, ep, desired, nil)
		}
	}
	if err := ops.confirmPorts(ctx, group, endpoints); err != nil {
		return false, err
	}
	return true, nil
}

// A supplied view may already be stale even when it needs no patch. Success
// covers only the metadata re-read here, never the picker's observation.
func (ops *Operations) confirmPorts(ctx context.Context, group *r.Replica, endpoints []r.Endpoint) error {
	for i := range endpoints {
		ep := &endpoints[i]
		old := recorded(&group.State, ep.Member.Slot)
		if old == nil || old.Pod.Name == "" {
			return ErrUnsafe
		}
		pod := &corev1.Pod{}
		err := ops.Reader.Get(ctx, client.ObjectKey{Namespace: ops.Namespace, Name: old.Pod.Name}, pod)
		if ep.Absent && apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		ports, set := pod.Annotations[Ports]
		if pod.UID != ep.Member.Pod.UID || pod.ResourceVersion != ep.ResourceVersion || !set || ports != ep.Ports {
			return ErrChanging
		}
	}
	return ops.guard(ctx, group, nil)
}

// Replace requests eviction of the exact excluded Pod while its peers serve.
func (ops *Operations) Replace(ctx context.Context, group *r.Replica, view *r.Topology) error {
	status := &group.State
	lost, endpoints := status.Excluded, view.Target.Endpoints
	if !authorized(group, view, r.Replace) || status.GrowthClaim != "" || lost == nil {
		return ErrUnsafe
	}
	members, err := roster(status, endpoints)
	if err != nil || len(status.Admitted)+1 != len(endpoints) {
		return ErrUnsafe
	}
	for i, member := range members {
		ep := &endpoints[i]
		if member == nil {
			continue
		}
		if member.Pod.UID == lost.Pod.UID || !matches(member, ep) || ep.IP == "" || !ep.PortsSet || ep.Ports != portValue(member) {
			return ErrUnsafe
		}
	}
	ep := &endpoints[lost.Slot]
	// The Pod was removed from the group, whichever process runs in it now.
	if ep.Absent || ep.Member.Pod != lost.Pod || !ep.PortsSet || ep.Ports != "" || ep.ResourceVersion == "" ||
		lost.Pod.UID == status.LeaderPodUID {
		return ErrUnsafe
	}
	if err := ops.guard(ctx, group, nil); err != nil {
		return err
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: lost.Pod.Name, Namespace: ops.Namespace}}
	return ops.SubResource("eviction").Create(ctx, pod, &policyv1.Eviction{
		ObjectMeta: pod.ObjectMeta,
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{
			UID: &lost.Pod.UID, ResourceVersion: &ep.ResourceVersion,
		}},
	})
}

// Withdraw closes the recorded ports of every participant it can still name,
// even when another one is missing or was changed by a different writer.
// Success is a fresh read of closed metadata on every remaining Pod.
func (ops *Operations) Withdraw(ctx context.Context, group *r.Replica) (bool, error) {
	action, status := group.State.Pending, &group.State
	if action == nil || action.Kind != r.Withdraw || action.ID == "" || !action.Issued {
		return false, ErrUnsafe
	}
	if len(status.Admitted) == 0 && status.Excluded == nil {
		return false, ErrUnsafe
	}
	var blocked error
	changed := false
	withdraw := func(member *api.Member) {
		wrote, err := ops.withdraw(ctx, group, member)
		changed = changed || wrote
		if err != nil {
			blocked = err
		}
	}
	for i := range status.Admitted {
		withdraw(&status.Admitted[i])
	}
	// Retirement can interrupt the publish that would have closed this Pod.
	if status.Excluded != nil {
		withdraw(status.Excluded)
	}
	return !changed && blocked == nil, blocked
}

func (ops *Operations) withdraw(ctx context.Context, group *r.Replica, member *api.Member) (bool, error) {
	if member.Pod.UID == "" || member.Pod.Name == "" {
		return false, ErrUnsafe
	}
	pod := &corev1.Pod{}
	err := ops.Reader.Get(ctx, client.ObjectKey{Namespace: ops.Namespace, Name: member.Pod.Name}, pod)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	ports, set := pod.Annotations[Ports]
	if set && ports == "" {
		return false, nil
	}
	// The recorded offer gives no authority over a successor of this Pod.
	if !set || pod.UID != member.Pod.UID || ports != portValue(member) ||
		pod.Labels[SetLabel] != group.Spec.LWS.Name || pod.Labels[KeyLabel] != group.State.GroupKey {
		return false, r.ErrOfferChanged
	}
	ep := &r.Endpoint{Member: *member, Ports: ports, PortsSet: set, ResourceVersion: pod.ResourceVersion}
	if err := ops.patch(ctx, group, ep, "", nil); err != nil {
		return false, err
	}
	return true, nil
}
