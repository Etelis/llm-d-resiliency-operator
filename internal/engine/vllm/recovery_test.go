// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package vllm_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type roundTrip func(*http.Request) (int, string)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	code, body := fn(req)
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func runtimeFor(t *testing.T, server roundTrip) (*vllm.Runtime, *r.Target) {
	t.Helper()
	secret := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(secret, []byte("test-only"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := &vllm.Options{APIPort: 8000, StorePort: 29600, Timeout: time.Second, PauseTimeout: time.Second, RanksPerPod: 1, APIKeyFile: secret}
	key := filepath.Join(t.TempDir(), "launcher")
	if err := os.WriteFile(key, []byte("launcher-only"), 0o600); err != nil {
		t.Fatal(err)
	}
	live := vllm.LiveOptions{Enabled: true, LauncherPort: 9256, RPCPort: 13345, LauncherKeyFile: key}
	driver, err := vllm.NewRuntime(opts, live, func(http.RoundTripper) http.RoundTripper { return server })
	if err != nil {
		t.Fatal(err)
	}
	target := &r.Target{Recover: true, Model: "model"}
	for index := range int32(4) {
		name := fmt.Sprintf("pod-%d", index)
		m := api.Member{Slot: index, Pod: api.Ref{Name: name, UID: types.UID(name)}, ContainerID: "container-" + name}
		target.Endpoints = append(target.Endpoints, r.Endpoint{IP: fmt.Sprintf("192.0.2.%d", index), Member: m})
	}
	return driver, target
}

func TestRuntimeIdentities(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{
		"valid", "unsupported", "foreign", "missing", "wrong-rank", "shared-pod",
		"standby", "stale-health", "diagnosing",
	} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			driver, target := runtimeFor(t, func(req *http.Request) (int, string) {
				index, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "192.0.2."))
				if err != nil {
					t.Error(err)
					return 400, ""
				}
				want := "Bearer test-only"
				if req.URL.Port() == "9256" {
					want = "Bearer launcher-only"
				}
				if req.Header.Get("Authorization") != want || req.Method != http.MethodGet {
					t.Error("wrong request")
				}
				switch req.URL.Path {
				case "/v1/fault_tolerance/status":
					if tc == "missing" {
						return 404, ""
					}
					if tc == "wrong-rank" {
						index++
					}
					state := "healthy"
					if tc == "diagnosing" {
						state = tc
					}
					if tc == "valid" && index == 3 {
						state = "dead"
					}
					return 200, fmt.Sprintf(`{"schema_version":1,"total_engines":1,"engines":[{"id":%d,"status":%q,`+
						`"iro":{"pod_uid":"pod-%d","launcher_id":"boot","instance":"first","epoch":"first","roster_digest":%q}}]}`,
						index, state, index, strings.Repeat("a", 64))
				case "/health":
					if tc == "stale-health" {
						return 503, ""
					}
					return 200, ""
				case fmt.Sprintf("/ranks/%d", index):
					if tc == "unsupported" {
						return 404, ""
					}
					uid, local, state, id := index, 1, "started", "first"
					if tc == "foreign" {
						uid++
					}
					if tc == "shared-pod" {
						local = 2
					}
					if tc == "standby" {
						state, id = "standby", ""
					}
					return 200, fmt.Sprintf(`{"protocol":2,"launcher_id":"boot","qualified":true,"rank":%d,`+
						`"pod_uid":"pod-%d","local_dp_size":%d,`+
						`"size":4,"state":%q,"request_id":%q}`,
						index, uid, local, state, id)
				}
				t.Error(req.URL.Path)
				return 404, ""
			})
			snap := driver.Observe(t.Context(), target)
			for index, sample := range snap.Samples {
				expect, verified := r.Serving, true
				switch tc {
				case "unsupported", "foreign", "shared-pod":
					expect, verified = r.Unknown, false
				case "missing", "wrong-rank":
					expect = r.Starting
				case "standby":
					expect = r.Standby
				case "diagnosing":
					expect = r.Diagnosing
				case "stale-health":
					expect = r.Unknown
				case "valid":
					if index == 3 {
						expect = r.Terminal
					}
				}
				if sample.LayoutVerified != verified || sample.State != expect {
					t.Errorf("%+v", sample)
				}
			}
		})
	}
}

func TestRuntimeCommand(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{r.Pause, r.ScaleDown, r.ScaleUp, "partial", "wrong-uid", "unissued"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			driver, target := runtimeFor(t, func(req *http.Request) (int, string) {
				calls.Add(1)
				if req.Method != http.MethodPost || req.URL.Path != "/v1/fault_tolerance/apply" || req.URL.Hostname() == "192.0.2.3" {
					t.Error("wrong recipient", req.URL)
				}
				payload, err := io.ReadAll(req.Body)
				var body struct {
					Kind   string `json:"instruction"`
					ID     string `json:"request_id"`
					Params struct {
						Removed []int `json:"removed_dp_ranks"`
						Size    int   `json:"new_data_parallel_size"`
					} `json:"params"`
				}
				if err != nil || json.Unmarshal(payload, &body) != nil || body.ID != "operation" {
					t.Error("wrong command")
				}
				switch kind {
				case r.Pause:
					if body.Kind != "pause" || req.URL.Hostname() == "192.0.2.1" {
						t.Error("paused waiting peer")
					}
				case r.ScaleUp:
					if body.Kind != "scale_up" || body.Params.Size != 4 {
						t.Error("wrong growth")
					}
				case "partial":
					if req.URL.Hostname() == "192.0.2.1" {
						return 503, ""
					}
				default:
					if body.Kind != "scale_down" || len(body.Params.Removed) != 1 || body.Params.Removed[0] != 3 {
						t.Error("wrong exclusion")
					}
				}
				return 202, `{"request_id":"operation"}`
			})
			status := &api.ReplicaStatus{DrainID: "closed"}
			for _, ep := range target.Endpoints {
				m := ep.Member
				m.Instance, m.LauncherID = "first", "boot"
				status.Admitted = append(status.Admitted, m)
			}
			status.Pending = &api.Action{Kind: r.ScaleDown, Removing: 3, ID: "operation", Issued: true}
			want := int32(3)
			switch kind {
			case r.ScaleUp:
				status.Pending.Kind = r.ScaleUp
				status.Pending.Removing = 0
				status.Excluded = &status.Admitted[3]
				status.GrowthClaim = api.GrowthAdmitted
				replacement := status.Admitted[3]
				replacement.Instance = ""
				replacement.Pod.UID = "replacement"
				replacement.ContainerID = "replacement"
				target.Endpoints[3].Member.Pod.UID = "replacement"
				target.Endpoints[3].Member.ContainerID = "replacement"
				status.Pending.Joining = []api.Member{replacement}
				status.Admitted = status.Admitted[:3]
			case r.Pause:
				status.Pending.Kind = r.Pause
				status.Pending.Participants = []int32{0, 2}
				want = 2
			case "wrong-uid":
				target.Endpoints[2].Member.Pod.UID = "new"
				want = 0
			case "unissued":
				status.Pending.Issued = false
				want = 0
			}
			status.MembershipEpoch, status.RosterDigest = "first", r.RosterDigest(status.Admitted)
			status.Pending.ExpectedEpoch, status.Pending.TargetDigest = "first", r.RosterDigest(status.Admitted[:3])
			switch kind {
			case r.ScaleUp:
				joined := status.Pending.Joining[0]
				joined.Instance = status.Pending.ID
				status.Pending.TargetDigest = r.RosterDigest(append(slices.Clone(status.Admitted), joined))
			case r.Pause:
				status.Pending.TargetDigest = status.RosterDigest
			}
			status.Pending.StartedAt = metav1.NewMicroTime(time.Now())
			status.AttemptsRemaining = 7
			status.Pending.Deadline = metav1.NewMicroTime(time.Now().Add(time.Minute))
			status.IncidentDeadline = status.Pending.Deadline.DeepCopy()
			err := driver.Dispatch(t.Context(), target, status)
			if (err != nil) != (kind == "partial" || want == 0) || calls.Load() != want {
				t.Fatalf("%v calls=%d", err, calls.Load())
			}
		})
	}
}

func TestIdleRequiresBothGauges(t *testing.T) {
	t.Parallel()
	const running = "# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running 0\n"
	const waiting = "# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting 0\n"
	for name, data := range map[string]string{
		"idle": running + waiting, "missing": running, "empty": "", "invalid": running + "invalid !!", "busy": running + waiting +
			"vllm:num_requests_waiting{engine=\"2\"} 1\n", "nan": running + waiting + "vllm:num_requests_waiting{engine=\"2\"} NaN\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			driver, target := runtimeFor(t, func(req *http.Request) (int, string) {
				if req.URL.Path != "/metrics" || req.Method != http.MethodGet {
					t.Error("wrong endpoint")
				}
				return http.StatusOK, data
			})
			peer := target.Endpoints[0].Member
			peer.Instance = "first"
			if err := driver.Idle(t.Context(), target, []api.Member{peer}); (err == nil) != (name == "idle") {
				t.Fatal(err)
			}
		})
	}
}

func TestObservationReportsConflictingFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		mask string
		want int
	}{
		{"null", 0},
		{"[0,0,0,0]", 0},
		{"[0,0,1,0]", 2},
		{"[1,0,0,0]", -1},
		{"[0,0,1,1]", -1},
		{"[0,0,2,0]", -1},
		{"[0,0]", -1},
	} {
		t.Run(tc.mask, func(t *testing.T) {
			t.Parallel()
			driver, target := runtimeFor(t, func(req *http.Request) (int, string) {
				if req.URL.Hostname() != "192.0.2.0" {
					return 404, ""
				}
				switch req.URL.Path {
				case "/ranks/0":
					return 200, `{"protocol":2,"launcher_id":"boot","qualified":true,"rank":0,` +
						`"pod_uid":"pod-0","local_dp_size":1,"size":4,"state":"started","request_id":"initial"}`
				case "/health":
					return 200, ""
				case "/v1/fault_tolerance/status":
					return 200, fmt.Sprintf(`{"schema_version":1,"engines":[{"id":0,"status":"unhealthy","mask":%s,`+
						`"iro":{"pod_uid":"pod-0","launcher_id":"boot","instance":"initial","epoch":"initial","roster_digest":%q}}]}`,
						tc.mask, strings.Repeat("a", 64))
				}
				return 404, ""
			})
			sample := driver.Observe(t.Context(), target).Samples[0]
			if sample.State != r.Waiting || sample.SuspectWorker != tc.want {
				t.Fatal(sample)
			}
		})
	}
}

func TestObserveAdmittedRanks(t *testing.T) {
	t.Parallel()
	driver, target := runtimeFor(t, func(req *http.Request) (int, string) {
		key := req.Header.Get("Authorization")
		if req.Method != http.MethodGet {
			t.Error("observer requested a mutation")
		}
		index, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "192.0.2."))
		if err != nil {
			t.Error(err)
			return 400, ""
		}
		if index > 1 {
			if key != "" || req.URL.Port() == "9256" {
				t.Error("unadmitted target received private access")
			}
			return 401, ""
		}
		if req.URL.Port() == "9256" {
			if key != "Bearer launcher-only" {
				t.Error("wrong launcher key")
			}
			return 200, fmt.Sprintf(`{"protocol":2,"launcher_id":"boot","qualified":true,"rank":%d,"pod_uid":"pod-%d","local_dp_size":1,`+
				`"size":4,"state":"started","request_id":"first"}`, index, index)
		}
		if index != 0 || key != "Bearer test-only" {
			t.Error("engine key used outside the admitted instance")
		}
		if req.URL.Path == "/health" {
			return 200, ""
		}
		return 200, `{"schema_version":1,"total_engines":1,"engines":[{"id":0,"status":"healthy"}]}`
	})
	target.Recover = false
	target.Endpoints[0].ReadInstance = "first"
	target.Endpoints[1].ReadInstance = "stale"
	snap := driver.Observe(t.Context(), target)
	for i, sample := range snap.Samples {
		want := r.Unknown
		if i == 0 {
			want = r.Serving
		}
		if sample.State != want || sample.CanBootstrap {
			t.Errorf("unexpected observation at rank %d: %+v", i, sample)
		}
	}
}
