// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
)

type Operations struct {
	client.Client
	Reader    client.Reader
	Namespace string
	Port      int
	Gates     interface {
		Withdrawn(context.Context, *r.Replica) error
	}
}

var ErrUnsafe = errors.New("unverified Pod operation")

func (ops *Operations) guard(ctx context.Context, group *r.Replica) error {
	if group.UID == "" || group.ResourceVersion == "" || group.Namespace != ops.Namespace || ops.Port <= 0 || ops.Port > 65535 ||
		group.State.Pending == nil || group.State.Pending.ID == "" {
		return ErrUnsafe
	}
	current := &api.EngineGroup{}
	if err := ops.Reader.Get(ctx, client.ObjectKeyFromObject(group), current); err != nil {
		return err
	}
	if current.UID != group.UID || current.ResourceVersion != group.ResourceVersion {
		return ErrChanging
	}
	return nil
}

func (ops *Operations) patch(ctx context.Context, group *r.Replica, ep *r.Endpoint, stamp, ports string) error {
	if ep.ResourceVersion == "" || ep.Member.Pod.UID == "" || stamp == "" {
		return ErrUnsafe
	}
	data, err := json.Marshal([]map[string]string{
		{"op": "test", "path": "/metadata/uid", "value": string(ep.Member.Pod.UID)},
		{"op": "test", "path": "/metadata/resourceVersion", "value": ep.ResourceVersion},
		{"op": "test", "path": "/metadata/annotations/llm-d.ai~1active-ports", "value": ep.Ports},
		{"op": "replace", "path": "/metadata/annotations/llm-d.ai~1active-ports", "value": ports},
		{"op": "add", "path": "/metadata/annotations/iro.llm-d.ai~1route-id", "value": stamp},
	})
	if err != nil {
		return err
	}
	if err := ops.guard(ctx, group); err != nil {
		return err
	}
	obj := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: ep.Member.Pod.Name, Namespace: ops.Namespace}}
	return ops.Patch(ctx, obj, client.RawPatch(types.JSONPatchType, data))
}

func matches(member *api.Member, ep *r.Endpoint) bool {
	expected := *member
	expected.Instance, expected.LauncherID = "", ""
	return expected == ep.Member && ep.IP != ""
}

// Route changes one Pod per fresh read. It reports done only after observing
// every change, including the inactive gates needed to fence old writers.
func (ops *Operations) Route(ctx context.Context, group *r.Replica, topology *r.Topology, advertise bool) (bool, error) {
	status := &group.State
	action := status.Pending
	if advertise && (action == nil || action.Kind != r.Resume || !action.Issued) ||
		!topology.Isolated || !topology.Stable || !topology.Gated || !topology.Target.Recover || group.DeletionTimestamp != nil ||
		action == nil || action.ID == "" || action.Kind != r.Resume && action.Kind != r.Drain &&
		action.Kind != r.Verify && action.Kind != r.Bootstrap {
		return false, ErrUnsafe
	}
	if action.Kind == r.Drain && status.Excluded != nil && (!action.Issued || status.GrowthClaim != api.GrowthAdmitted) {
		return false, ErrUnsafe
	}
	bootstrap := action.Kind == r.Verify || action.Kind == r.Bootstrap
	if bootstrap && (action.ID != status.DrainID || status.RouteID != "" || status.GrowthClaim != "") {
		return false, ErrUnsafe
	}
	open := action.Kind == r.Resume
	target := &topology.Target
	members := status.Admitted
	if action.Kind == r.Bootstrap {
		members = action.Joining
	}
	if open && (len(status.Admitted) == 0 || status.DrainID == "" || status.RouteID != "") {
		return false, ErrUnsafe
	}
	for i := range target.Endpoints {
		ep := &target.Endpoints[i]
		if ep.Absent && ep.IP == "" && ep.Stamp == "" && ep.Ports == "" && (open || action.Kind == r.Drain) &&
			status.Excluded != nil && int(status.Excluded.Slot) == i {
			continue
		}
		admitted := slices.ContainsFunc(members, func(member api.Member) bool { return matches(&member, ep) })
		lost := r.UnavailableMember(status)
		if !admitted && status.Excluded == nil && action.Kind == r.Drain && lost != nil && int(lost.Slot) == i {
			// Close the original Pod even while it terminates. A successor
			// stays untouched. Gate proof is still required before shrinking.
			if ep.Member.Pod.UID != lost.Pod.UID && (ep.Absent || ep.Member.Pod.UID != "") && ep.Stamp == "" && ep.Ports == "" {
				continue
			}
			admitted = ep.Member.Pod == lost.Pod && ep.IP == ""
		}
		if !admitted && (status.Excluded == nil || int(status.Excluded.Slot) != i || ep.Ports != "") {
			return false, ErrUnsafe
		}
		if open && !admitted {
			continue
		}
		if !admitted && action.Kind == r.Drain && ep.Stamp == "" &&
			(len(action.Joining) != 1 || !matches(&action.Joining[0], ep)) {
			continue
		}
		desired := gate.Stamp(group.UID, action.ID, ep.Member.Pod.UID, open)
		if open && !action.Issued {
			desired = gate.ProbeStamp(group.UID, action.ID, ep.Member.Pod.UID)
		}
		port := strconv.Itoa(ops.Port)
		if ep.Stamp == desired {
			switch {
			case open && action.Issued && ep.Ports == port, ep.Ports == "" && !advertise:
				continue
			case advertise && ep.Ports == "":
				return false, ops.patch(ctx, group, ep, desired, port)
			default:
				return false, ErrUnsafe
			}
		}
		if advertise {
			return false, ErrUnsafe
		}
		if bootstrap {
			if ep.Ports != "" || ep.Stamp != "" || !admitted {
				return false, ErrUnsafe
			}
			return false, ops.patch(ctx, group, ep, desired, "")
		}
		expected := ""
		if open {
			expected = gate.Stamp(group.UID, status.DrainID, ep.Member.Pod.UID, false)
			if action.Issued {
				expected = gate.ProbeStamp(group.UID, action.ID, ep.Member.Pod.UID)
			}
		}
		if !open && admitted {
			expected = gate.Stamp(group.UID, status.RouteID, ep.Member.Pod.UID, true)
		}
		if !open && !admitted && gate.ClosedFor(ep.Stamp, group.UID, ep.Member.Pod.UID) {
			expected = ep.Stamp
		}
		if ep.Stamp != expected || open && ep.Ports != "" || !open && admitted && ep.Ports != strconv.Itoa(ops.Port) {
			return false, ErrUnsafe
		}
		return false, ops.patch(ctx, group, ep, desired, "")
	}
	return true, nil
}

func (ops *Operations) Replace(ctx context.Context, group *r.Replica, view *r.Topology) error {
	status := &group.State
	lost, action := status.Excluded, status.Pending
	endpoints := view.Target.Endpoints
	if !view.Isolated || !view.Stable || !view.Gated || !view.Target.Recover || group.DeletionTimestamp != nil ||
		status.RouteID == "" || status.GrowthClaim != "" || action == nil || action.Kind != r.Replace || lost == nil ||
		lost.Slot < 1 || int(lost.Slot) >= len(endpoints) ||
		len(status.Admitted)+1 != len(endpoints) || lost.Pod.UID == group.State.LeaderPodUID {
		return ErrUnsafe
	}
	ep := &endpoints[lost.Slot]
	if !matches(lost, ep) || ep.Ports != "" || ep.ResourceVersion == "" || lost.Pod.UID == "" ||
		!gate.ClosedFor(ep.Stamp, group.UID, ep.Member.Pod.UID) {
		return ErrUnsafe
	}
	for _, member := range status.Admitted {
		if member.Pod.UID == lost.Pod.UID || member.Slot == lost.Slot {
			return ErrUnsafe
		}
	}
	if err := ops.guard(ctx, group); err != nil {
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

// Withdraw closes only the recorded offer, including after a partial drain.
func (ops *Operations) Withdraw(ctx context.Context, group *r.Replica) (bool, error) {
	action := group.State.Pending
	if action == nil || action.Kind != r.Withdraw || action.OfferID == "" || action.ID == "" ||
		group.State.RouteID != "" && group.State.RouteID != action.OfferID ||
		len(group.State.Admitted) == 0 {
		return false, ErrUnsafe
	}
	var blocked error
	changed := false
	for _, member := range group.State.Admitted {
		if member.Pod.UID == "" || member.Pod.Name == "" {
			blocked = ErrUnsafe
			continue
		}
		pod := &corev1.Pod{}
		err := ops.Reader.Get(ctx, client.ObjectKey{Namespace: ops.Namespace, Name: member.Pod.Name}, pod)
		if apierrors.IsNotFound(err) || err == nil && pod.UID != member.Pod.UID {
			continue
		}
		if err != nil {
			blocked = err
			continue
		}
		ports, has := pod.Annotations[Ports]
		stamp := pod.Annotations[GateID]
		desired := gate.Stamp(group.UID, action.ID, pod.UID, false)
		if stamp == desired && has && ports == "" {
			continue
		}
		offered := gate.Stamp(group.UID, action.OfferID, pod.UID, true)
		candidate := group.State.RouteID == "" && stamp == gate.ProbeStamp(group.UID, action.OfferID, pod.UID) && ports == ""
		previous := group.State.DrainID
		closed := previous != "" && stamp == gate.Stamp(group.UID, previous, pod.UID, false) && ports == ""
		if !has || pod.Labels[SetLabel] != group.Spec.LWS.Name || pod.Labels[KeyLabel] != group.State.GroupKey ||
			stamp != offered && !closed && !candidate {
			blocked = r.ErrOfferChanged
			continue
		}
		ep := &r.Endpoint{Member: member, Ports: ports, ResourceVersion: pod.ResourceVersion}
		if err := ops.patch(ctx, group, ep, desired, ""); err != nil {
			blocked = err
			continue
		}
		changed = true
	}
	if changed || blocked != nil || ops.Gates == nil {
		return false, blocked
	}
	// A missing Pod or successor UID cannot acknowledge the original gate.
	return ops.Gates.Withdrawn(ctx, group) == nil, nil
}
