// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	EngineAnnotation = "iro.llm-d.ai/engine"
	Version          = 1

	Serving    = "Serving"
	Waiting    = "Waiting"
	Diagnosing = "Diagnosing"
	Paused     = "Paused"
	Missing    = "Missing"
	Terminal   = "Terminal"
	Unknown    = "Unknown"
	Starting   = "Starting"

	Diagnose = "Diagnose"
	Wait     = "Wait"
	Block    = "Block"
	Ready    = "Ready"
	Commit   = "Commit"
	Command  = "Command"
	Replace  = "Replace"
	Publish  = "Publish"
	Withdraw = "Withdraw"
)

var (
	ErrCheckpoint   = errors.New("invalid recovery checkpoint")
	ErrOfferChanged = errors.New("routing changed")
)

// DrainPolicy describes a settled workload's allowance for planned interruptions.
type DrainPolicy struct {
	Desired     int64
	Unsettled   bool
	Invalid     bool
	AllowSingle bool
	External    bool
}

type Inventory struct {
	Policy    DrainPolicy
	Mode      string
	Desired   int64
	Leaders   []api.ReplicaBinding
	Unmanaged int
}

// Replica carries one independent working copy. LWSRecovery supplies the shared owner and version.
type Replica struct {
	*api.LWSRecovery
	State api.ReplicaStatus
}

// Checkpointed reports whether a former participant can still affect recovery.
func Checkpointed(st *api.ReplicaStatus) bool {
	return st.Pending != nil || len(st.Admitted) > 0 || st.GrowthClaim != "" || st.Excluded != nil || st.EngineState != ""
}

type Endpoint struct {
	Member          api.Member
	IP              string
	ResourceVersion string
	Ports           string
	PortsSet        bool
	Absent          bool
	Terminal        bool
}

type Topology struct {
	Policy   DrainPolicy
	Mode     string
	Target   Target
	Owner    metav1.OwnerReference
	Stable   bool
	Isolated bool
}

type Target struct {
	Engine    string
	LookupID  string
	Endpoints []Endpoint
	Model     string
	Recover   bool
}

// Same compares workload identity. LookupID is derived from the pending action.
func (target *Target) Same(other *Target) bool {
	if other == nil || target.Model != other.Model || target.Engine != other.Engine ||
		target.Recover != other.Recover {
		return false
	}
	return slices.EqualFunc(target.Endpoints, other.Endpoints, func(a, b Endpoint) bool {
		return a.IP == b.IP && a.Member == b.Member && a.Absent == b.Absent && a.Terminal == b.Terminal
	})
}

type Sample struct {
	Member api.Member
	State  string
}

type Snapshot struct {
	Expected int
	Samples  []Sample
	Engine   any
}

type Observation struct {
	Snapshot *Snapshot
	Started  time.Time
	Since    time.Time
}

// Input contains a fresh observation and the last durable plugin checkpoint.
type Input struct {
	Target    *Target
	Snapshot  *Snapshot
	State     *api.ReplicaStatus
	Confirmed bool
}

// Decision proposes one effect or a checkpoint of verified native progress.
type Decision struct {
	Kind       string
	Reason     string
	State      string
	Payload    string
	Removing   int32
	Joining    []api.Member
	Disruptive bool
	Admitted   []api.Member
	Excluded   *api.Member
}

type Observer interface {
	Observe(context.Context, *Target) *Snapshot
}

// Planner must be pure so a fresh observation can revalidate a saved decision.
type Planner interface {
	Plan(Input) Decision
}

type Verifier interface {
	Verify(context.Context, Input, []api.Member) error
}

// ActionExecutor is optional. Only plugins that issue native commands implement it.
type ActionExecutor interface {
	Dispatch(context.Context, Input) error
}

// Plugin keeps engine-specific state in versioned JSON.
type Plugin interface {
	Observer
	Planner
	Verifier
}

// SameMember compares a live identity with the checkpoint, ignoring its routing assignment.
func SameMember(a, b *api.Member) bool {
	left, right := *a, *b
	left.Port, right.Port = 0, 0
	return left == right
}

// InheritedOffer identifies a serving annotation that survived a container
// restart. A missing Pod, an unresponsive engine or a new Pod is insufficient.
func InheritedOffer(st *api.ReplicaStatus, target *Target) *api.Member {
	inherited := func(old *api.Member) bool {
		if old == nil || old.Slot < 0 || int(old.Slot) >= len(target.Endpoints) || old.Port <= 0 || old.Port > 65535 {
			return false
		}
		ep := &target.Endpoints[old.Slot]
		live := &ep.Member
		return !ep.Absent && !ep.Terminal && ep.PortsSet && ep.Ports == strconv.Itoa(int(old.Port)) &&
			old.Pod.UID != "" && old.Pod == live.Pod && old.Slot == live.Slot &&
			old.ContainerID != "" && live.ContainerID != "" && old.ContainerID != live.ContainerID &&
			live.RestartCount > old.RestartCount
	}
	for i := range st.Admitted {
		if inherited(&st.Admitted[i]) {
			return &st.Admitted[i]
		}
	}
	if inherited(st.Excluded) {
		return st.Excluded
	}
	return nil
}

// Published metadata is a membership check. It cannot prove a drained or healthy router.
func Published(target *Target, members []api.Member) bool {
	if len(members) == 0 {
		return false
	}
	for i := range members {
		m := &members[i]
		if m.Slot < 0 || int(m.Slot) >= len(target.Endpoints) || target.Endpoints[m.Slot].Absent ||
			!SameMember(&target.Endpoints[m.Slot].Member, m) {
			return false
		}
	}
	for i := range target.Endpoints {
		ep := &target.Endpoints[i]
		desired := ""
		for _, member := range members {
			if int(member.Slot) == i {
				if member.Port > 0 {
					desired = strconv.Itoa(int(member.Port))
				}
				break
			}
		}
		if ep.Absent && ep.Member.Pod.UID == "" && desired == "" {
			continue
		}
		if !ep.PortsSet || ep.Ports != desired {
			return false
		}
	}
	return true
}

var LWSGVK = schema.GroupVersionKind{Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet"}

type LWSState uint8

const (
	LWSUnsettled LWSState = iota
	LWSGone
	LWSUnmanaged
	LWSReady
)

// LWSObservation keeps the LWS identity even while its parent is unsettled.
// Only a ready observation carries inventory. Desired zero means retirement.
type LWSObservation struct {
	State     LWSState
	Owner     metav1.OwnerReference
	Spec      api.GroupSpec
	Inventory *Inventory
}

func Bound(group *api.LWSRecovery) bool {
	ref := metav1.GetControllerOf(group)
	lws := group.Spec.LWS
	return ref != nil && ref.Kind == LWSGVK.Kind && ref.APIVersion == LWSGVK.GroupVersion().String() &&
		lws.UID != "" && ref.UID == lws.UID && ref.Name == lws.Name && group.Name == lws.Name &&
		slices.Contains(group.Finalizers, api.Finalizer)
}
