// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery

import (
	"context"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	Serving    = "Serving"
	Waiting    = "Waiting"
	Diagnosing = "Diagnosing"
	Paused     = "Paused"
	Succeeded  = "Succeeded"
	Running    = "Running"
	Failed     = "Failed"
	Missing    = "Missing"
	Terminal   = "Terminal"
	Unknown    = "Unknown"
	Standby    = "Standby"
	Starting   = "Starting"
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

// Replica carries one independent working copy. EngineGroup supplies the shared owner and version.
type Replica struct {
	*api.EngineGroup
	State api.ReplicaStatus
}

// Checkpointed reports whether a former participant can still affect recovery.
func Checkpointed(st *api.ReplicaStatus) bool {
	return st.Pending != nil || len(st.Admitted) > 0 || st.DrainID != "" || st.RouteID != "" ||
		st.GrowthClaim != "" || st.Excluded != nil
}

type Endpoint struct {
	Member          api.Member
	IP              string
	ResourceVersion string
	Ports           string
	Stamp           string
	// Absent means no Pod exists or its fresh, closed replacement has never been assigned a node.
	Absent bool
	// ReadInstance permits authenticated reads of an admitted rank in Observe mode.
	ReadInstance string
}

type Topology struct {
	Policy   DrainPolicy
	Mode     string
	Target   Target
	Owner    metav1.OwnerReference
	Stable   bool
	Isolated bool
	Gated    bool
}

type Target struct {
	LookupID  string
	Endpoints []Endpoint
	Model     string
	// Reject unsupported layouts for recovery while retaining status observation.
	Recover bool
}

func (target *Target) Same(other *Target) bool {
	if other == nil || target.Model != other.Model || target.Recover != other.Recover {
		return false
	}
	return slices.EqualFunc(target.Endpoints, other.Endpoints, func(a, b Endpoint) bool {
		return a.IP == b.IP && a.Member == b.Member && a.ReadInstance == b.ReadInstance
	})
}

type Sample struct {
	ActiveID        string
	MembershipEpoch string
	RosterDigest    string
	TargetDigest    string
	PauseID         string
	AbsentID        string
	Prepared        bool
	Pristine        bool
	Member          api.Member
	State           string
	CommandID       string
	CommandState    string
	LayoutVerified  bool
	CanBootstrap    bool
	// SuspectWorker is a reported worker slot, zero for no report and
	// negative for an inconsistent report. Only Terminal proves a loss.
	SuspectWorker int
}

type Snapshot struct {
	Expected int
	Samples  []Sample
}

type Observation struct {
	// Unstable means the workload is still scaling or rolling out.
	Unstable bool
	// Published is checked from live route metadata before each decision.
	Published bool
	Snapshot  *Snapshot
	Started   time.Time
	// Since begins the uninterrupted run of the same terminal identities.
	Since time.Time
}

type Driver interface {
	Observe(context.Context, *Target) *Snapshot
	Idle(context.Context, *Target, []api.Member) error
	Dispatch(context.Context, *Target, *api.ReplicaStatus) error
	Launch(context.Context, *Target, *api.ReplicaStatus) error
	Verify(context.Context, *Target, []api.Member) error
}
