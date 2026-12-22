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
	Mode     string
	Target   Target
	Owner    metav1.OwnerReference
	Stable   bool
	Isolated bool
	Gated    bool
}

type Target struct {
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
	Member         api.Member
	State          string
	CommandID      string
	CommandState   string
	LayoutVerified bool
	CanBootstrap   bool
	// SuspectWorker is a reported worker slot, zero for no report and
	// negative for an inconsistent report. Only Terminal proves a loss.
	SuspectWorker int
}

type Snapshot struct {
	Expected int
	Samples  []Sample
}

type Observation struct {
	// Published is checked from live route metadata before each decision.
	Published bool
	Snapshot  *Snapshot
	Started   time.Time
	// Since begins the uninterrupted run of the same terminal identities.
	Since time.Time
}

type Sampler interface {
	Observe(context.Context, *Target) *Snapshot
}

type Driver interface {
	Sampler
	Idle(context.Context, *Target, []api.Member) error
	Dispatch(context.Context, *Target, *api.GroupStatus) error
	Launch(context.Context, *Target, *api.GroupStatus) error
	Verify(context.Context, *Target, []api.Member) error
}
