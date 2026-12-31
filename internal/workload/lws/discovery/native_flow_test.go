// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	eg "github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/sglang"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

type nativeFlow struct {
	source  *fixture
	key     client.ObjectKey
	pods    []client.ObjectKey
	plugins map[string]r.Plugin
	rec     *eg.Reconciler
}

func newNativeFlow(t *testing.T, engine string, plugins map[string]r.Plugin) *nativeFlow {
	t.Helper()
	const size = 3
	src, _, set := setup(t)
	store, ctx := src.Client, t.Context()
	run := &nativeFlow{source: src, key: client.ObjectKeyFromObject(set), plugins: plugins}
	must(t, store.Get(ctx, run.key, set))
	set.SetOwnerReferences(nil)
	set.SetLabels(nil)
	set.SetAnnotations(map[string]string{
		d.ModeKey: api.Recover, d.RoleKey: "decode", d.ModelKey: "model", r.EngineAnnotation: engine,
	})
	must(t, unstructured.SetNestedField(set.Object, int64(size), "spec", "leaderWorkerTemplate", "size"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "spec", "replicas"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "status", "replicas"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "status", "updatedReplicas"))
	must(t, store.Update(ctx, set))
	lead := leader(0)
	workers := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name: lead.Name, UID: "workers", Namespace: lead.Namespace, OwnerReferences: owner(lead, "Pod", "v1"),
	}}
	must(t, store.Create(ctx, workers))
	must(t, store.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: src.Namespace},
		Data:       map[string]string{"confirmWindow": "1s"},
	}))
	for index := range size {
		pod := leader(0)
		if index > 0 {
			pod.Name += fmt.Sprintf("-%d", index)
			pod.UID = types.UID(pod.Name)
			pod.Labels[d.IndexLabel] = strconv.Itoa(index)
			pod.Annotations[d.Prefix+"leader-name"] = lead.Name
			pod.OwnerReferences = owner(workers, "StatefulSet", "apps/v1")
			pod.Status.PodIP = fmt.Sprintf("10.1.1.%d", index+1)
			pod.Status.ContainerStatuses[0].ContainerID = pod.Name
		}
		must(t, store.Create(ctx, pod))
		run.pods = append(run.pods, client.ObjectKeyFromObject(pod))
	}
	run.restart()
	return run
}

func (run *nativeFlow) restart() {
	src := run.source
	run.rec = &eg.Reconciler{
		Client: src.Client, Reader: src.Reader, Namespace: src.Namespace, Discovery: src,
		Disruption: src.policy(), Engines: run.plugins,
		Timeout: 5 * time.Second, Enabled: true,
		Ops: &d.Operations{Client: src.Client, Reader: src.Reader, Namespace: src.Namespace},
	}
}

func (run *nativeFlow) tick(t *testing.T) *api.ReplicaStatus {
	t.Helper()
	ctx := t.Context()
	_, err := run.rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
	must(t, err)
	group := &api.LWSRecovery{}
	must(t, run.source.Reader.Get(ctx, run.key, group))
	if len(group.Status.Replicas) != 1 {
		t.Fatalf("expected one replica, got %+v", group.Status)
	}
	return &group.Status.Replicas[0]
}

func (run *nativeFlow) pod(t *testing.T, index int) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{}
	must(t, run.source.Reader.Get(t.Context(), run.pods[index], pod))
	return pod
}

func (run *nativeFlow) ports(t *testing.T, expected ...string) {
	t.Helper()
	for index, want := range expected {
		if got, ok := run.pod(t, index).Annotations[d.Ports]; !ok || got != want {
			t.Fatalf("slot %d ports=%q present=%v, expected %q", index, got, ok, want)
		}
	}
}

func (run *nativeFlow) serving(t *testing.T, count int) *api.ReplicaStatus {
	t.Helper()
	var row *api.ReplicaStatus
	for range 12 {
		row = run.tick(t)
		if row.Pending == nil && row.VerifiedAt != nil && len(row.Admitted) == count {
			return row
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("expected %d serving members, got %+v", count, row)
	return nil
}

// Only HTTP and the API server are simulated. Both plugins share the same
// controller, discovery, checkpoint and conditional Pod patch path.
type nativeWire struct {
	mu           sync.Mutex
	silent       bool
	dead         bool
	paused       [3]bool
	partialPause bool
	commands     map[string]map[int]string
	masked       bool
	partial      bool
	reads        int
	resizeError  bool
	refuse       int
	pinned       map[int]bool
	unexpected   []string
}

func (wire *nativeWire) plugins(t *testing.T) map[string]r.Plugin {
	t.Helper()
	wire.refuse = -1
	wire.commands = map[string]map[int]string{}
	wire.pinned = map[int]bool{}
	key := filepath.Join(t.TempDir(), "test-key")
	must(t, os.WriteFile(key, []byte("fixture"), 0o600))
	guard := func(http.RoundTripper) http.RoundTripper { return wire }
	first, err := vllm.NewRuntime(&vllm.Options{
		APIPort: 8000, StorePort: 29600, RanksPerPod: 1, Timeout: time.Second, PauseTimeout: time.Second, APIKeyFile: key,
	}, true, guard)
	must(t, err)
	second, err := sglang.NewRuntime(&sglang.Options{APIPort: 30000, Timeout: time.Second, APIKeyFile: key}, true, guard)
	must(t, err)
	return map[string]r.Plugin{"vllm": first, "sglang": second}
}

func (wire *nativeWire) RoundTrip(req *http.Request) (*http.Response, error) {
	wire.mu.Lock()
	defer wire.mu.Unlock()
	if req.Body != nil {
		defer req.Body.Close()
	}
	host, err := strconv.Atoi(strings.TrimPrefix(req.URL.Hostname(), "10.1.1."))
	if err != nil || host < 1 || host > 3 || wire.silent && host == 3 {
		return nil, io.ErrUnexpectedEOF
	}
	var body string
	var code int
	switch req.URL.Port() {
	case "8000":
		code, body = wire.vllm(req, host-1)
	case "30000":
		code, body = wire.sglang(req, host-1)
	}
	if code == 0 {
		wire.unexpected = append(wire.unexpected, req.Method+" "+req.URL.String())
		return nil, io.ErrUnexpectedEOF
	}
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

//nolint:gocritic // Match the HTTP status and body at the call site.
func (wire *nativeWire) vllm(req *http.Request, slot int) (int, string) {
	switch req.Method + " " + req.URL.Path {
	case "GET /health":
		return 200, ""
	case "POST /v1/completions":
		return 200, `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`
	case "GET /v1/fault_tolerance/status":
		status, fault := "healthy", ""
		if wire.dead && slot == 2 {
			status = "dead"
		}
		if wire.paused[slot] {
			status, fault = "unhealthy", "FaultTolerancePause"
		}
		return 200, fmt.Sprintf(`{"schema_version":1,"total_engines":1,"engines":[{"id":%d,"status":%q,"fault_info":%q}]}`,
			slot, status, fault)
	case "POST /v1/fault_tolerance/apply":
		var cmd struct {
			Instruction string `json:"instruction"`
			ID          string `json:"request_id"`
			Params      struct {
				Removed []int `json:"removed_dp_ranks"`
			} `json:"params"`
		}
		if json.NewDecoder(req.Body).Decode(&cmd) != nil || cmd.ID == "" || slot == 2 {
			return 0, ""
		}
		switch cmd.Instruction {
		case "pause":
			wire.paused[slot] = true
		case "scale_down":
			if !wire.paused[slot] || len(cmd.Params.Removed) != 1 || cmd.Params.Removed[0] != 2 {
				return 0, ""
			}
			wire.paused[slot] = false
		default:
			return 0, ""
		}
		if wire.commands[cmd.Instruction] == nil {
			wire.commands[cmd.Instruction] = map[int]string{}
		}
		if wire.commands[cmd.Instruction][slot] != "" {
			return 0, ""
		}
		wire.commands[cmd.Instruction][slot] = cmd.ID
		if wire.partialPause && cmd.Instruction == "pause" && slot == 1 {
			wire.paused[slot] = false
			return http.StatusServiceUnavailable, ""
		}
		return 202, fmt.Sprintf(`{"message":"accepted","request_id":%q}`, cmd.ID)
	}
	return 0, ""
}

//nolint:gocritic // Match the HTTP status and body at the call site.
func (wire *nativeWire) sglang(req *http.Request, slot int) (int, string) {
	if slot > 0 {
		if req.Method == http.MethodGet && req.URL.Path == "/health" {
			return 200, ""
		}
		return 0, ""
	}
	switch req.Method + " " + req.URL.Path {
	case "GET /ready":
		return 200, ""
	case "GET /is_scaling_elastic_ep":
		err := "null"
		if wire.resizeError {
			err = `"timeout"`
		}
		return 200, fmt.Sprintf(`{"is_scaling_elastic_ep":false,"effective_ep_size":12,"pending_ep_size":null,
 "scale_phase":"idle","last_error":%s,"operation_id":null,"retired_ranks":[],"safe_to_terminate_ranks":[]}`, err)
	case "GET /server_info":
		wire.reads++
		count := 12
		if wire.partial {
			count--
		}
		states := make([]string, count)
		for rank := range count {
			states[rank] = fmt.Sprintf(`{"is_scaling_elastic_ep":%t,"effective_ep_size":12,"pending_ep_size":null,
 "scale_phase":"idle","elastic_ep_last_error":null}`, rank == 5 && wire.masked)
		}
		return 200, fmt.Sprintf(`{"served_model_name":"model","nnodes":3,"node_rank":0,"tp_size":12,"attn_dp_size":12,
 "dp_size":1,"elastic_ep_backend":"mooncake","max_ep_size":null,"moe_a2a_backend":"mooncake",
 "internal_states":[%s]}`, strings.Join(states, ","))
	case "POST /generate":
		var pin struct {
			Rank *int `json:"routed_dp_rank"`
		}
		if json.NewDecoder(req.Body).Decode(&pin) != nil || pin.Rank == nil {
			return 0, ""
		}
		rank := *pin.Rank
		wire.pinned[rank] = true
		if rank == wire.refuse {
			return 200, `{"text":"","meta_info":{"finish_reason":{"type":"abort","message":"DP rank is not active."}}}`
		}
		return 200, fmt.Sprintf(`{"text":"","meta_info":{"dp_rank":%d,"completion_tokens":8,
 "finish_reason":{"type":"length","length":8}}}`, rank)
	}
	return 0, ""
}

func TestNativeShrinkThroughDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		initial := run.serving(t, 3)
		run.ports(t, "8000", "8000", "8000")
		wire.silent = true
		for range 3 {
			if row := run.tick(t); row.VerifiedAt != nil || row.Pending != nil {
				t.Fatalf("timeout authorized action: %+v", row)
			}
			time.Sleep(time.Second)
		}
		run.ports(t, "8000", "8000", "8000")
		wire.silent, wire.dead = false, true
		if run.tick(t).Pending != nil {
			t.Fatal("one observation authorized shrink")
		}
		time.Sleep(time.Second)
		issued := run.tick(t)
		if issued.Pending == nil || issued.Pending.Kind != r.Command || !issued.Pending.Issued {
			t.Fatalf("no native pause: %+v", issued)
		}
		run.restart()
		settled := run.serving(t, 2)
		if settled.Excluded == nil || *settled.Excluded != initial.Admitted[2] || settled.EngineState == "" ||
			len(wire.unexpected) > 0 || len(wire.commands) != 2 {
			t.Fatalf("wrong recovery: %+v, %+v", settled, wire.unexpected)
		}
		for _, instruction := range []string{"pause", "scale_down"} {
			ids := wire.commands[instruction]
			if len(ids) != 2 || ids[0] == "" || ids[0] != ids[1] {
				t.Fatalf("%s commands %v", instruction, ids)
			}
		}
		run.ports(t, "8000", "8000", "")
	})
}

func TestNativeRejoinThroughDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{}
		run := newNativeFlow(t, "sglang", wire.plugins(t))
		initial := run.serving(t, 3)
		run.ports(t, "30000", "", "")
		hold := func() {
			t.Helper()
			row := run.tick(t)
			if row.Pending != nil || row.Excluded != nil || row.VerifiedAt != nil ||
				!slices.Equal(row.Admitted, initial.Admitted) || row.EngineState != initial.EngineState {
				t.Fatalf("changed unverified membership: %+v", row)
			}
			run.ports(t, "30000", "", "")
			time.Sleep(time.Second)
		}
		reads := wire.reads
		wire.silent = true
		hold()
		pod := run.pod(t, 2)
		status := &pod.Status.ContainerStatuses[0]
		status.State = corev1.ContainerState{Terminated: exit(status.ContainerID, "Error")}
		must(t, run.source.Client.Status().Update(t.Context(), pod))
		hold()
		hold()
		if wire.reads != reads {
			t.Fatal("sent a collective request during a worker loss")
		}

		pod = run.pod(t, 2)
		status = &pod.Status.ContainerStatuses[0]
		status.LastTerminationState = status.State
		status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}}
		status.ContainerID = "restarted"
		status.RestartCount++
		must(t, run.source.Client.Status().Update(t.Context(), pod))
		wire.silent = false
		hold()
		run.restart()
		hold()
		// The first healthy reply was cached. A delayed rejoin still needs
		// a fresh scheduler response and a successful pin to every rank.
		wire.partial = true
		hold()
		wire.partial, wire.masked = false, true
		hold()
		wire.masked, wire.resizeError = false, true
		hold()
		wire.resizeError, wire.refuse = false, 11
		hold()
		wire.refuse = -1
		clear(wire.pinned)
		full := run.tick(t)
		if full.VerifiedAt == nil || full.Admitted[2].ContainerID != "restarted" || full.Excluded != nil ||
			full.EngineState != `{"version":1,"width":12,"dp_ranks":12,"restarts":1}` ||
			len(wire.pinned) != 12 || len(wire.unexpected) > 0 || len(wire.commands) > 0 {
			t.Fatalf("wrong rejoin: %+v, %+v", full, wire.unexpected)
		}
		run.ports(t, "30000", "", "")
	})
}

func TestNativeUncertainPauseThroughDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{partialPause: true}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		initial := run.serving(t, 3)
		wire.dead = true
		run.tick(t)
		time.Sleep(time.Second)
		issued := run.tick(t)
		if issued.Pending == nil || !issued.Pending.Issued || len(wire.commands["pause"]) != 2 {
			t.Fatalf("missing pause: %+v", issued)
		}
		run.restart()
		for _, delay := range []time.Duration{time.Second, 4 * time.Minute} {
			time.Sleep(delay)
			row := run.tick(t)
			if row.Pending == nil || row.Pending.ID != issued.Pending.ID || row.VerifiedAt != nil ||
				!slices.Equal(row.Admitted, initial.Admitted) || len(wire.unexpected) != 0 || len(wire.commands) != 1 {
				t.Fatalf("replayed or discarded an uncertain pause: %+v, %+v", row, wire.unexpected)
			}
			run.ports(t, "8000", "8000", "8000")
		}
	})
}

func TestNativeCompoundFaultThroughDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		initial := run.serving(t, 3)
		wire.dead = true
		for range 8 {
			run.tick(t)
			if len(wire.commands["scale_down"]) == 2 {
				break
			}
			time.Sleep(time.Second)
		}
		id := wire.commands["scale_down"][0]
		if id == "" || wire.commands["scale_down"][1] != id {
			t.Fatal("expected one removal sent to both survivors")
		}
		// The leader reports success while a second fault prevents
		// verification of the full surviving cohort.
		wire.paused[1] = true
		saved := run.tick(t)
		if saved.Pending != nil || saved.Excluded != nil || saved.VerifiedAt != nil ||
			!slices.Equal(saved.Admitted, initial.Admitted) || !strings.Contains(saved.EngineState, id) ||
			!strings.Contains(saved.EngineState, `"removed":[2]`) {
			t.Fatalf("unexpected checkpoint after native progress: %+v", saved)
		}
		must(t, run.source.Client.Delete(t.Context(), run.pod(t, 2)))
		wire.paused[1] = false
		run.restart()
		for range 3 {
			time.Sleep(time.Second)
			row := run.tick(t)
			if row.Pending != nil || row.Excluded != nil || row.VerifiedAt != nil || row.EngineState != saved.EngineState ||
				!slices.Equal(row.Admitted, initial.Admitted) || len(wire.unexpected) != 0 || len(wire.commands) != 2 {
				t.Fatalf("replayed removal or claimed service after ambiguous membership: %+v", row)
			}
		}
	})
}

func TestNativeTurnoverDuringCommandThroughDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{partialPause: true}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		run.serving(t, 3)
		wire.dead = true
		run.tick(t)
		time.Sleep(time.Second)
		issued := run.tick(t)
		if issued.Pending == nil || !issued.Pending.Issued {
			t.Fatal("expected an unresolved command")
		}
		pod := run.pod(t, 1)
		restartProcess(pod, false)
		must(t, run.source.Client.Status().Update(t.Context(), pod))
		run.restart()
		for range 3 {
			time.Sleep(time.Second)
			row := run.tick(t)
			run.ports(t, "8000", "", "8000")
			if !reflect.DeepEqual(row.Pending, issued.Pending) || row.Excluded != nil || row.VerifiedAt != nil ||
				row.AttemptsRemaining != issued.AttemptsRemaining || !row.IncidentDeadline.Equal(issued.IncidentDeadline) ||
				row.GrowthClaim != issued.GrowthClaim || !slices.Equal(row.Admitted, issued.Admitted) ||
				len(wire.commands) != 1 || len(wire.unexpected) != 0 {
				t.Fatalf("withdrawal disturbed an unresolved command: %+v", row)
			}
		}
	})
}

func TestNativeDiagnosisTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		run.serving(t, 3)
		wire.silent = true
		first := run.tick(t)
		if first.DiagnosisDeadline == nil || time.Until(first.DiagnosisDeadline.Time) != 75*time.Second {
			t.Fatalf("missing diagnosis deadline: %+v", first)
		}
		time.Sleep(74 * time.Second)
		run.restart()
		run.tick(t)
		run.ports(t, "8000", "8000", "8000")
		time.Sleep(time.Second)
		row := run.tick(t)
		blocked := meta.FindStatusCondition(row.Conditions, "Blocked")
		if blocked == nil || blocked.Status != metav1.ConditionTrue || blocked.Reason != "DiagnosisTimedOut" ||
			row.Pending != nil || row.IncidentDeadline != nil || row.Excluded != nil || len(wire.commands) != 0 {
			t.Fatalf("unexpected timeout: %+v", row)
		}
		run.ports(t, "", "", "")
		wire.silent = false
		if run.serving(t, 3).DiagnosisDeadline != nil {
			t.Fatal("verified service retained the old deadline")
		}
		run.ports(t, "8000", "8000", "8000")
	})
}

func TestTransientDiagnosisClearsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wire := &nativeWire{}
		run := newNativeFlow(t, "vllm", wire.plugins(t))
		cfg := &corev1.ConfigMap{}
		must(t, run.source.Client.Get(t.Context(), client.ObjectKey{Name: r.ConfigName, Namespace: run.key.Namespace}, cfg))
		cfg.Data["diagnosisTimeout"] = "10s"
		must(t, run.source.Client.Update(t.Context(), cfg))
		run.serving(t, 3)
		wire.silent = true
		first := run.tick(t)
		if first.DiagnosisDeadline == nil || time.Until(first.DiagnosisDeadline.Time) != 10*time.Second {
			t.Fatal("configured timeout was ignored")
		}
		time.Sleep(9 * time.Second)
		wire.silent = false
		if run.serving(t, 3).DiagnosisDeadline != nil {
			t.Fatal("healthy sample did not end diagnosis")
		}
		time.Sleep(2 * time.Second)
		wire.silent = true
		next := run.tick(t)
		if next.DiagnosisDeadline == nil || time.Until(next.DiagnosisDeadline.Time) != 10*time.Second {
			t.Fatal("second outage inherited a stale deadline")
		}
		run.ports(t, "8000", "8000", "8000")
	})
}
