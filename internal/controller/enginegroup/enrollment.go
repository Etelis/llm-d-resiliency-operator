// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"encoding/json"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

// Stay below the default 1.5 MiB etcd request limit. Count current metadata,
// then leave room for the aggregate conditions, counters and API bookkeeping.
const (
	checkpointBytes = 1 << 20
	summaryBytes    = 16 << 10
)

// The largest roster has the survivors, the excluded Pod and one joining
// worker. Each slot also reserves its retirement UID and all four slot lists.
// The fixed part covers binding, action, route IDs, conditions and separators.
func reservation(size int32) int {
	return 4096 + (int(size)+1)*1408
}

func enrollmentRoom(group *api.EngineGroup) int {
	envelope := *group
	envelope.Status.Replicas = nil
	raw, err := json.Marshal(&envelope)
	if err != nil {
		return 0
	}
	remaining := checkpointBytes - summaryBytes - len(raw)
	// Reserve every persisted entry first, even a retiring or oversized legacy row.
	for i := range group.Status.Replicas {
		row := &group.Status.Replicas[i]
		data, err := json.Marshal(row)
		if err != nil {
			return 0
		}
		remaining -= max(reservation(row.Size), len(data)+1)
	}
	return remaining
}

// Bound the serialized bytes, including escapes, without truncating identities.
func bounded(value string, limit int) bool {
	if len(value) > limit {
		return false
	}
	encoded, err := json.Marshal(value)
	return err == nil && len(encoded) <= limit+2
}

func boundedBinding(binding *api.ReplicaBinding) bool {
	return binding.Size >= 1 && binding.Size <= 256 && bounded(binding.GroupIndex.StrVal, 63) &&
		bounded(binding.GroupKey, 63) && bounded(binding.Revision, 63) &&
		bounded(binding.LeaderPodName, 253) && bounded(string(binding.LeaderPodUID), 64)
}

func boundedSnapshot(snapshot *r.Snapshot, size int32) bool {
	if len(snapshot.Samples) > int(size) {
		return false
	}
	for i := range snapshot.Samples {
		member := &snapshot.Samples[i].Member
		if !bounded(member.Pod.Name, 253) || !bounded(string(member.Pod.UID), 64) ||
			!bounded(member.Address, 45) || !bounded(member.ContainerID, 256) || !bounded(member.Instance, 128) ||
			!bounded(member.LauncherID, 128) {
			return false
		}
	}
	return true
}
