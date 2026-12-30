// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery_test

import (
	"testing"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestExplicitMembership(t *testing.T) {
	t.Parallel()
	leader := api.Member{Pod: api.Ref{Name: "leader", UID: "one"}, ContainerID: "first"}
	worker := api.Member{Slot: 1, Pod: api.Ref{Name: "worker", UID: "two"}, ContainerID: "second"}
	roster := []api.Member{leader}
	roster[0].Port = 8000
	for _, tc := range []struct {
		name    string
		ports   string
		present bool
		absent  bool
		want    bool
	}{
		{"closed", "", true, false, true},
		{"omitted", "", false, false, false},
		{"gone", "", false, true, true},
		{"unremoved", "8000", true, false, false},
		{"malformed", "8000abc", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := &r.Target{Endpoints: []r.Endpoint{
				{Member: leader, PortsSet: true, Ports: "8000"},
				{Member: worker, PortsSet: tc.present, Ports: tc.ports},
			}}
			if tc.absent {
				target.Endpoints[1] = r.Endpoint{Member: api.Member{Slot: 1}, Absent: true}
			}
			if r.Published(target, roster) != tc.want {
				t.Fatal("incorrect membership")
			}
			target.Endpoints[0].Member.RestartCount++
			if r.Published(target, roster) {
				t.Fatal("a different container inherited an offer")
			}
		})
	}
}
