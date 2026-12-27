// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/gate"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing/pin"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

// Use the real discovery, controller, Kubernetes writes, engine client,
// budget and routing verifier. Only the API server and the wire peers are fake.
type flow struct {
	t            *testing.T
	rec          *enginegroup.Reconciler
	key          client.ObjectKey
	pods         [4]*corev1.Pod
	mu           sync.Mutex
	state        [4]string
	request      [4]string
	outcome      [4]string
	instance     [4]string
	epoch        [4]string
	digest       [4]string
	target       [4]string
	pause        [4]string
	unqualified  bool
	preparing    bool
	absent       [4]bool
	delayedPause bool
	calls        []string
	started      time.Time
	busy         bool
	badRoute     bool
	inhibit      bool
	standby      bool
	starting     bool
	gateOpen     bool
	loseInitial  bool
	victim       int
	failLastPin  bool
	privatePins  int
	publicPins   int
}

func newFlow(t *testing.T, configure ...func(*unstructured.Unstructured)) *flow {
	t.Helper()
	binder, parent, set := setup(t)
	store := binder.Client
	ctx := t.Context()
	must(t, store.Get(ctx, client.ObjectKeyFromObject(parent), parent))
	annotations := parent.GetAnnotations()
	annotations[d.SingleDrainKey] = "true"
	parent.SetAnnotations(annotations)
	must(t, unstructured.SetNestedField(parent.Object, "target", "status", "targetRevision"))
	must(t, unstructured.SetNestedField(parent.Object, int64(0), "status", "updatingSlices"))
	must(t, unstructured.SetNestedSlice(parent.Object, []any{map[string]any{
		"name": "decode", "desiredReplicas": int64(1), "replicas": int64(1), "updatedReplicas": int64(1),
	}}, "status", "roleStatuses"))
	must(t, store.Update(ctx, parent))
	must(t, store.Get(ctx, client.ObjectKeyFromObject(set), set))
	labels := set.GetLabels()
	labels["disaggregatedset.x-k8s.io/revision"] = "target"
	set.SetLabels(labels)
	must(t, unstructured.SetNestedField(set.Object, int64(4), "spec", "leaderWorkerTemplate", "size"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "spec", "replicas"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "status", "replicas"))
	must(t, unstructured.SetNestedField(set.Object, int64(1), "status", "updatedReplicas"))
	for _, edit := range configure {
		edit(set)
	}
	must(t, store.Update(ctx, set))
	lead := leader(0)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
		Name: lead.Name, UID: "workers", Namespace: "serving",
		OwnerReferences: owner(lead, "Pod", "v1"),
	}}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: r.ConfigName, Namespace: lead.Namespace}, Data: map[string]string{
		"confirmWindow": "2s", "actionTimeout": "60s", "growthTimeout": "180s",
	}}
	must(t, store.Create(ctx, cm))
	must(t, store.Create(ctx, sts))
	run := &flow{t: t, started: time.Now()}
	for index := range run.pods {
		pod := leader(0)
		if index > 0 {
			pod.Name += fmt.Sprintf("-%d", index)
			pod.UID = types.UID(pod.Name)
			pod.Labels[d.IndexLabel] = strconv.Itoa(index)
			pod.Annotations[d.Prefix+"leader-name"] = lead.Name
			pod.OwnerReferences = owner(sts, "StatefulSet", "apps/v1")
			pod.Status.PodIP = fmt.Sprintf("10.1.1.%d", index+1)
			pod.Status.ContainerStatuses[0].ContainerID = pod.Name
		}
		must(t, store.Create(ctx, pod))
		run.pods[index] = pod
		run.state[index] = "healthy"
		run.instance[index] = "initial"
	}
	initial := make([]api.Member, 0, len(run.pods))
	for i := range int32(len(run.pods)) {
		pod := run.pods[i]
		initial = append(initial, api.Member{
			Slot: i, Pod: d.Ref(pod), ContainerID: pod.Status.ContainerStatuses[0].ContainerID,
			Address: pod.Status.PodIP, Instance: "initial", LauncherID: "boot-" + string(pod.UID),
		})
	}
	for i := range run.pods {
		run.epoch[i], run.digest[i] = "initial", r.RosterDigest(initial)
	}
	groups := discover(t, binder, set)
	if len(groups) != 1 {
		t.Fatal("expected one observed LWS replica")
	}
	run.key = client.ObjectKeyFromObject(groups[0].EngineGroup)
	token := filepath.Join(t.TempDir(), "token")
	must(t, os.WriteFile(token, []byte("test-only"), 0o600))
	opts := &vllm.Options{APIPort: 8000, StorePort: 29600, Timeout: time.Second, PauseTimeout: time.Second, RanksPerPod: 1, APIKeyFile: token}
	wire := func(http.RoundTripper) http.RoundTripper { return run }
	key := filepath.Join(t.TempDir(), "launcher")
	must(t, os.WriteFile(key, []byte("launcher-only"), 0o600))
	live := vllm.LiveOptions{Enabled: true, Bootstrap: true, LauncherPort: 9256, RPCPort: 13345, LauncherKeyFile: key}
	driver, err := vllm.NewRuntime(opts, live, wire)
	must(t, err)
	verifier, err := routing.New("http://router", "probe-only", 8200, time.Second, wire)
	must(t, err)
	run.rec = &enginegroup.Reconciler{
		Namespace: "serving", Reader: store, Client: store, Source: binder, Engine: driver,
		Timeout: 2 * time.Second, Traffic: verifier, Enabled: true,
		Ops: &d.Operations{Reader: store, Client: store, Namespace: "serving", Port: 8200, Gates: verifier},
	}
	return run
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (run *flow) RoundTrip(req *http.Request) (*http.Response, error) {
	run.mu.Lock()
	defer run.mu.Unlock()
	if req.Body != nil {
		defer req.Body.Close()
	}
	host := req.URL.Hostname()
	header := make(http.Header)
	if host == "router" {
		var err error
		host, _, err = net.SplitHostPort(req.Header.Get("X-Llm-D-Pin-Host-Port"))
		if err != nil {
			return nil, err
		}
	}
	index, err := strconv.Atoi(strings.TrimPrefix(host, "10.1.1."))
	if err != nil || index < 1 || index > 4 {
		return nil, fmt.Errorf("unknown address %s", host)
	}
	slot := index - 1
	var pod corev1.Pod
	if err := run.rec.Reader.Get(req.Context(), client.ObjectKeyFromObject(run.pods[slot]), &pod); err != nil {
		return nil, err
	}
	code, body := run.reply(req, header, &pod, slot)
	return &http.Response{StatusCode: code, Header: header, Body: io.NopCloser(strings.NewReader(body))}, nil
}

const completion = `{"usage":{"completion_tokens":8},"choices":[{"finish_reason":"length"}]}`

//nolint:gocritic // The fake endpoint returns the HTTP code and body.
func (run *flow) reply(req *http.Request, header http.Header, pod *corev1.Pod, index int) (int, string) {
	stamp := pod.Annotations[d.GateID]
	switch req.URL.Path {
	case gate.StatusPath:
		if run.gateOpen && index == run.victim {
			stamp = "open/unexpected"
		}
		return 200, fmt.Sprintf(`{"bootID":"boot","podUID":%q,"route":%q,"inFlight":0,"admissions":0,`+
			`"template":%q,"revision":"shared"}`,
			pod.UID, stamp, pod.Labels[d.RevisionLabel])
	case "/v1/completions":
		if req.URL.Host != "router" && req.Header.Get(pin.Header) == "" {
			if pod.Annotations[d.Ports] != "" {
				run.t.Error("unfenced direct decode")
			}
			return 200, completion
		}
		proof, valid := pin.Verify("probe-only", req.Header.Get(pin.Header), time.Now())
		if req.URL.Host != "router" && (!proof.Candidate() || req.Header.Get("Authorization") != "" || req.URL.Host != proof.Address) {
			run.t.Error("standalone probe must target its private gate without gateway credentials")
			return 503, ""
		}
		if !valid || proof.UID != string(pod.UID) || proof.Route != stamp || proof.Template != pod.Labels[d.RevisionLabel] ||
			proof.Revision != "shared" || proof.Address != req.Header.Get(pin.AddressHeader) ||
			proof.Candidate() != (pod.Annotations[d.Ports] == "") || run.badRoute {
			return 503, ""
		}
		if proof.Candidate() {
			run.privatePins++
			if run.failLastPin && run.privatePins == len(run.pods) {
				return 503, ""
			}
		} else {
			run.publicPins++
		}
		header.Set(pin.NonceHeader, proof.Nonce)
		header.Set(gate.UIDHeader, string(pod.UID))
		header.Set(gate.RouteHeader, stamp)
		return 200, completion
	case "/metrics":
		waiting := 0
		if run.busy {
			waiting = 1
		}
		return 200, fmt.Sprintf("# TYPE vllm:num_requests_running gauge\nvllm:num_requests_running 0\n"+
			"# TYPE vllm:num_requests_waiting gauge\nvllm:num_requests_waiting %d\n", waiting)
	case "/health":
		return 200, ""
	case "/v1/fault_tolerance/status":
		if req.Header.Get("Authorization") != "Bearer test-only" {
			return http.StatusUnauthorized, ""
		}
		fault := ""
		if run.state[index] == "unhealthy" {
			fault = "FaultTolerancePause"
		}
		absent := ""
		if run.absent[index] {
			absent = req.URL.Query().Get("request_id")
		}
		return 200, fmt.Sprintf(`{"schema_version":1,"total_engines":1,"engines":[{"id":%d,"status":%q,"fault_info":%q,`+
			`"last_ft_request_id":%q,"ft_state":%q,"iro":{"pod_uid":%q,"launcher_id":%q,"instance":%q,"pristine":%t,`+
			`"epoch":%q,"roster_digest":%q,"target_digest":%q,"pause_id":%q,"absent_id":%q}}]}`,
			index, run.state[index], fault, run.request[index], run.outcome[index], pod.UID, "boot-"+string(pod.UID), run.instance[index],
			run.request[index] == "", run.epoch[index], run.digest[index], run.target[index], run.pause[index], absent)
	case "/v1/fault_tolerance/apply":
		return run.instruct(req, pod, index)
	case "/ranks/" + strconv.Itoa(index):
		if req.Method == http.MethodPost {
			return run.instruct(req, pod, index)
		}
		if run.starting && index == run.victim {
			return 503, ""
		}
		state := "started"
		if run.instance[index] == "" {
			state = "standby"
		}
		return 200, fmt.Sprintf(`{"protocol":2,"launcher_id":%q,"qualified":%t,"pod_uid":%q,"rank":%d,"size":4,"local_dp_size":1,`+
			`"state":%q,"request_id":%q}`,
			"boot-"+string(pod.UID), !run.unqualified, pod.UID, index, state, run.instance[index])
	}
	run.t.Errorf("unexpected request %s", req.URL)
	return 404, ""
}

//nolint:gocritic // The fake endpoint returns the HTTP code and body.
func (run *flow) instruct(req *http.Request, pod *corev1.Pod, index int) (int, string) {
	var request struct {
		Instruction string `json:"instruction"`
		Initial     bool   `json:"initial"`
		Params      struct {
			Removed []int `json:"removed_dp_ranks"`
			Proof   struct {
				Epoch    string    `json:"epoch"`
				Target   string    `json:"target_digest"`
				UID      types.UID `json:"pod_uid"`
				Instance string    `json:"instance"`
				Launcher string    `json:"launcher_id"`
				Deadline int64     `json:"deadline_us"`
			} `json:"iro"`
		} `json:"params"`
		Digest string    `json:"roster_digest"`
		Boot   string    `json:"launcher_id"`
		Master string    `json:"master_ip"`
		ID     string    `json:"request_id"`
		UID    types.UID `json:"pod_uid"`
	}
	group := &api.EngineGroup{}
	if json.NewDecoder(req.Body).Decode(&request) != nil || run.rec.Reader.Get(req.Context(), run.key, group) != nil ||
		len(group.Status.Replicas) != 1 {
		return 409, ""
	}
	st := &group.Status.Replicas[0]
	if st.Pending == nil || st.Pending.ID != request.ID || st.DrainID == "" ||
		pod.Annotations[d.Ports] != "" {
		run.t.Error("uncheckpointed launch")
		return 409, ""
	}
	proof := request.Params.Proof
	if request.Instruction == "" {
		if request.Digest != st.Pending.TargetDigest || request.Boot != "boot-"+string(pod.UID) {
			run.t.Error("unbound launcher")
		}
	} else if proof.Epoch != run.epoch[index] || proof.Target != st.Pending.TargetDigest || proof.UID != pod.UID ||
		proof.Instance != run.instance[index] || proof.Launcher != "boot-"+string(pod.UID) ||
		proof.Deadline != st.Pending.Deadline.UnixMicro() {
		run.t.Error("unbound command")
		return 409, ""
	}
	if request.Initial {
		if st.Pending.Kind != r.Bootstrap || request.UID != pod.UID || request.Master != "10.1.1.1" ||
			run.instance[index] != "" && run.instance[index] != request.ID || req.Header.Get("Authorization") != "Bearer launcher-only" {
			run.t.Error("unsafe initial launch")
			return 409, ""
		}
		if run.instance[index] == "" {
			run.calls = append(run.calls, "start:"+strconv.Itoa(index))
		}
		run.instance[index] = request.ID
		run.epoch[index], run.digest[index] = request.ID, request.Digest
		if index == 1 && run.loseInitial {
			run.loseInitial = false
			return 503, ""
		}
		return 202, ""
	}
	if !st.Pending.Issued || request.Instruction == "scale_up" && st.GrowthClaim != api.GrowthAdmitted {
		run.t.Error("instruction issued without a persisted intent or growth admission")
		return 409, ""
	}
	if run.absent[index] && !slices.Contains(st.Pending.RetrySlots, int32(index)) {
		return 503, ""
	}
	run.absent[index] = false
	call := request.ID + ":" + request.Instruction + ":" + strconv.Itoa(index)
	if slices.Contains(run.calls, call) {
		run.t.Errorf("replayed %s", call)
	}
	run.calls = append(run.calls, call)
	if run.inhibit {
		return 503, ""
	}
	switch request.Instruction {
	case "pause":
		run.state[index] = "unhealthy"
		if !run.delayedPause || index != 0 {
			run.pause[index] = request.ID
		}
	case "scale_down":
		if !slices.Equal(request.Params.Removed, []int{run.victim}) || index == run.victim {
			run.t.Error("incorrect shrink participants")
		}
		run.request[index], run.outcome[index], run.state[index] = request.ID, "completed", "healthy"
		run.epoch[index], run.digest[index], run.pause[index] = request.ID, proof.Target, ""
	case "scale_up":
		run.request[index], run.outcome[index], run.target[index] = request.ID, "prepared", proof.Target
		if run.preparing {
			run.outcome[index] = "recovering"
		}
	case "":
		if request.UID != pod.UID || !run.standby || index != run.victim {
			run.t.Error("wrong standby")
		}
		for j := range run.pods {
			if j == index {
				continue
			}
			if run.outcome[j] != "prepared" || run.request[j] != request.ID {
				run.t.Error("premature launch")
			}
			run.outcome[j] = "completed"
			run.epoch[j], run.digest[j] = request.ID, run.target[j]
		}
		run.instance[index], run.state[index], run.standby = request.ID, "healthy", false
		run.epoch[index], run.digest[index] = request.ID, request.Digest
		run.request[index], run.outcome[index], run.pause[index] = "", "", ""
	default:
		run.t.Errorf("unknown command %q", request.Instruction)
	}
	return 202, fmt.Sprintf(`{"request_id":%q}`, request.ID)
}

func (run *flow) tick() *r.Replica {
	run.t.Helper()
	time.Sleep(time.Second)
	_, err := run.rec.Reconcile(run.t.Context(), ctrl.Request{NamespacedName: run.key})
	must(run.t, err)
	return run.read()
}

func (run *flow) read() *r.Replica {
	run.t.Helper()
	group := &api.EngineGroup{}
	must(run.t, run.rec.Reader.Get(run.t.Context(), run.key, group))
	if len(group.Status.Replicas) != 1 {
		run.t.Fatalf("expected 1 replica, got %+v", group.Status)
	}
	return &r.Replica{EngineGroup: group, State: group.Status.Replicas[0]}
}

func why(group *r.Replica, kind string) string {
	if c := meta.FindStatusCondition(group.State.Conditions, kind); c != nil {
		return c.Reason
	}
	return ""
}

func (run *flow) until(reason string) *r.Replica {
	run.t.Helper()
	var group *r.Replica
	for range 120 {
		group = run.tick()
		if why(group, "Blocked") == reason {
			return group
		}
	}
	run.t.Fatalf("waiting for %s: conditions=%v action=%+v", reason, group.State.Conditions, group.State.Pending)
	return nil
}

func (run *flow) fail() {
	run.victim = 3
	run.state[3] = "dead"
}

func TestRecoveryThroughController(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		initial := run.until("AllMembersServing")
		if !meta.IsStatusConditionTrue(initial.State.Conditions, "FullCapacity") {
			t.Fatal("no initial capacity")
		}
		run.fail()
		run.busy = true
		run.until("AwaitingDrain")
		if len(run.calls) > 0 {
			t.Fatal("proxy zero overrode running work")
		}
		run.busy = false
		reduced := run.until("ServiceVerified")
		st := &reduced.State
		if !meta.IsStatusConditionTrue(st.Conditions, "Available") || !meta.IsStatusConditionFalse(st.Conditions, "FullCapacity") ||
			len(st.Admitted) != 3 || st.Excluded == nil || st.GrowthClaim != "" {
			t.Fatalf("service before capacity: %+v", st)
		}
		ctx := t.Context()
		pod := &corev1.Pod{}
		key := client.ObjectKeyFromObject(run.pods[3])
		must(t, run.rec.Reader.Get(ctx, key, pod))
		if pod.Annotations[d.Ports] != "" {
			t.Fatal("victim still routed")
		}
		run.until("ReplacingWorker")
		if err := run.rec.Reader.Get(ctx, key, pod); !apierrors.IsNotFound(err) {
			t.Fatalf("victim still exists: %v", err)
		}
		run.addStandby("new-pod")
		full := run.until("AllMembersServing")
		if !meta.IsStatusConditionTrue(full.State.Conditions, "FullCapacity") || len(full.State.Admitted) != 4 ||
			full.State.Admitted[3].Pod.UID != "new-pod" || full.State.GrowthClaim != "" || full.State.Excluded != nil ||
			len(run.calls) != 10 {
			t.Fatalf("incomplete restoration: %+v calls=%v", full.State, run.calls)
		}
	})
}

func TestNoBlindReplayOrRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.inhibit = true
		run.until("CommandUnconfirmed")
		blocked := run.until("OutcomeUnknown")
		if len(run.calls) != 3 || blocked.State.Pending == nil || !blocked.State.Pending.Issued {
			t.Fatalf("replayed or lost pending intent: %+v", run.calls)
		}
		ctx := t.Context()
		must(t, run.rec.Client.Delete(ctx, blocked.EngineGroup))
		retiring := run.until("WaitingForIsolation")
		if retiring.State.Pending == nil || retiring.State.Pending.ID != blocked.State.Pending.ID ||
			!retiring.State.Pending.Issued {
			t.Fatal("forgot disputed command")
		}
		for _, pod := range run.pods {
			must(t, run.rec.Client.Delete(ctx, pod))
		}
		held := run.tick()
		if held.State.Pending == nil || held.State.Pending.ID != blocked.State.Pending.ID || !held.State.Pending.Issued {
			t.Fatal("Pod disappearance erased a disputed command")
		}
		run.attestIsolation(held)
		_, err := run.rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
		must(t, err)
		if err := run.rec.Reader.Get(ctx, run.key, &api.EngineGroup{}); !apierrors.IsNotFound(err) {
			t.Fatalf("retirement stalled: %v", err)
		}
	})
}

func TestWithdrawFailedOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.failLastPin = true
		retracted := run.until("AwaitingRoutedDecode")
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			if pod.Annotations[d.Ports] != "" || strings.HasPrefix(pod.Annotations[d.GateID], "open/") {
				t.Fatal("offered a client route before every pin succeeded", pod.Name)
			}
		}
		if retracted.State.Pending.Kind != r.Withdraw || retracted.State.RouteID != "" ||
			run.privatePins != 4 || run.publicPins != 0 || retracted.Status.AvailableReplicas != 0 {
			t.Fatalf("unverified offer accepted: %+v", retracted.State)
		}
		run.until("OfferWithdrawn")
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			if pod.Annotations[d.Ports] != "" || !strings.HasPrefix(pod.Annotations[d.GateID], "closed/") {
				t.Fatal("offer left open", pod.Name)
			}
		}
		run.failLastPin = false
		run.until("AllMembersServing")
	})
}

func TestConfigurationChangeRevokesOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until(r.Resume)
		run.tick()
		cm := &corev1.ConfigMap{}
		ctx := t.Context()
		key := client.ObjectKey{Namespace: run.key.Namespace, Name: r.ConfigName}
		must(t, run.rec.Reader.Get(ctx, key, cm))
		cm.Data["maxConcurrentGrowthPerSet"] = "0"
		must(t, run.rec.Client.Update(ctx, cm))
		run.until("InvalidConfiguration")
		held := run.until("OfferWithdrawn")
		if held.State.RouteID != "" || held.State.Pending.Kind != r.Withdraw || len(run.calls) != 0 {
			t.Fatal("invalid configuration authorized recovery")
		}
		cm.Data["maxConcurrentGrowthPerSet"] = "1"
		must(t, run.rec.Client.Update(ctx, cm))
		run.until("AllMembersServing")
	})
}

func TestDisabledAndUnknownAreReadOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.rec.Enabled = false
		run.fail()
		held := run.until("RecoveryDisabled")
		if why(held, "Available") != "Unhealthy" || !slices.Equal(held.State.Faulted, []int32{3}) || held.State.Pending != nil {
			t.Fatal("disabled manager did not report fault")
		}
		run.rec.Enabled = true
		run.state[3] = "unknown"
		run.until("UnprovenMembership")
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(original), pod))
			if pod.ResourceVersion != original.ResourceVersion {
				t.Fatal("read-only path modified pod", pod.Name)
			}
		}
		if len(run.calls) > 0 {
			t.Fatal("command issued in read-only mode")
		}
	})
}

func TestDrainResumesAfterLongRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.busy = true
		action := run.until("AwaitingDrain").State.Pending
		time.Sleep(2 * time.Minute)
		renewed := run.tick()
		if renewed.State.Pending == nil || renewed.State.Pending.ID != action.ID ||
			!renewed.State.Pending.Deadline.After(action.Deadline.Time) || len(run.calls) > 0 {
			t.Fatalf("lost drainage checkpoint: %+v", renewed.State)
		}
		run.busy = false
		run.until("ServiceVerified")
	})
}

func TestReloadBeforeDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		settled := run.until("AllMembersServing")
		if next := run.tick(); next.ResourceVersion != settled.ResourceVersion {
			t.Fatal("steady reconcile wrote status")
		}
		run.fail()
		drain := run.until(r.Drain)
		ctx := t.Context()
		cm := &corev1.ConfigMap{}
		must(t, run.rec.Reader.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: r.ConfigName}, cm))
		cm.Data["confirmWindow"] = "30s"
		must(t, run.rec.Client.Update(ctx, cm))
		next := run.tick()
		if next.State.Pending == nil || next.State.Pending.ID != drain.State.Pending.ID ||
			!next.State.Pending.Deadline.Equal(&drain.State.Pending.Deadline) {
			t.Fatal("reload replaced an existing drain or deadline")
		}
		run.until("ServiceVerified")
	})
}

func TestInitialLaunchRetainsIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.instance = [4]string{}
		run.loseInitial = true
		initial := run.until(r.Bootstrap)
		for len(run.calls) == 0 {
			time.Sleep(time.Second)
			_, err := run.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: run.key})
			if err != nil && !strings.Contains(err.Error(), "launch unconfirmed") {
				t.Fatal(err)
			}
			if time.Since(run.started) > time.Minute {
				t.Fatal("no launcher request")
			}
		}
		if len(run.calls) != 2 {
			t.Fatal("expected a partial launch")
		}
		full := run.until("AllMembersServing")
		if len(run.calls) != 4 || len(full.State.Admitted) != 4 {
			t.Fatal("unexpected launch count", run.calls)
		}
		for _, member := range full.State.Admitted {
			if member.Instance != initial.State.Pending.ID || member.Address == "" {
				t.Fatal("lost initial ID or address")
			}
		}
	})
}

func TestInitialRosterChangeBlocksLaunch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.instance = [4]string{}
		run.until(r.Bootstrap)
		worker := run.pods[2].DeepCopy()
		must(t, run.rec.Client.Delete(t.Context(), worker))
		worker.UID = "new-uid"
		worker.ResourceVersion = ""
		must(t, run.rec.Client.Create(t.Context(), worker))
		run.until("BootstrapMemberChanged")
		if len(run.calls) != 0 {
			t.Fatal("replacement inherited initial launch")
		}
	})
}

func TestReenrollmentPreservesCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		original := run.until(r.Drain)
		ctx := t.Context()
		store := run.rec.Client
		parent, set := d.Parent(), d.Set()
		must(t, store.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: "deepseek"}, parent))
		must(t, store.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: original.Spec.LWS.Name}, set))
		binder := &d.Source{Reader: store, Client: store, Namespace: run.key.Namespace, Container: "engine"}
		parent.SetAnnotations(nil)
		must(t, store.Update(ctx, parent))
		discover(t, binder, set)
		held := run.tick()
		if held.DeletionTimestamp == nil || held.State.Retirement == nil || held.State.Pending == nil ||
			held.State.Pending.ID != original.State.Pending.ID || held.State.Pending.Removing != 3 {
			t.Fatal("checkpoint lost on opt-out")
		}
		parent.SetAnnotations(map[string]string{d.ModeKey: api.Recover, d.ModelKey: "model"})
		must(t, store.Update(ctx, parent))
		groups := discover(t, binder, set)
		if len(groups) != 0 {
			t.Fatal("re-enrolled before the old checkpoint retired")
		}
		run.until("WaitingForIsolation")
		run.checkWithdrawn()
	})
}

func TestReopenAfterFailedReducedOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.until(r.Resume)
		run.badRoute = true
		run.until("AwaitingRoutedDecode")
		run.until("OfferWithdrawn")
		run.badRoute = false
		serving := run.until("ServiceVerified")
		if len(serving.State.Admitted) != 3 || len(run.calls) != 6 {
			t.Fatal("replayed shrink or restored wrong roster")
		}
	})
}

func TestRouteDriftCannotReportServing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		worker := &corev1.Pod{}
		must(t, run.rec.Client.Get(t.Context(), client.ObjectKeyFromObject(run.pods[1]), worker))
		worker.Annotations[d.Ports] = ""
		must(t, run.rec.Client.Update(t.Context(), worker))
		changed := run.tick()
		if why(changed, "Blocked") != "RoutingChanged" || meta.IsStatusConditionTrue(changed.State.Conditions, "Available") {
			t.Fatal("outdated service proof")
		}
	})
}

func TestConsecutiveRepairsPreserveSlotIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		prior := run.until("AllMembersServing")
		for round, slot := range []int{1, 2, 1} {
			run.victim = slot
			run.state[slot] = "dead"

			reduced := run.until("ServiceVerified")
			if reduced.State.Excluded == nil || int(reduced.State.Excluded.Slot) != slot ||
				reduced.State.Excluded.Pod.UID != prior.State.Admitted[slot].Pod.UID {
				t.Fatalf("wrong exclusion at %d", round)
			}
			run.until("ReplacingWorker")
			replacement := run.pods[slot].DeepCopy()
			replacement.UID = types.UID(fmt.Sprintf("successor-%d", round))
			replacement.ResourceVersion = ""
			replacement.Status.ContainerStatuses[0].ContainerID = string(replacement.UID)
			must(t, run.rec.Client.Create(t.Context(), replacement))
			run.standby = true
			run.instance[slot], run.request[slot], run.outcome[slot] = "", "", ""
			full := run.until("AllMembersServing")
			if full.UID != prior.UID || len(full.State.Admitted) != 4 ||
				full.State.Admitted[slot].Pod.UID != replacement.UID || full.State.LastCommandID == prior.State.LastCommandID ||
				len(run.calls) != (round+1)*10 {
				t.Fatal("prior round leaked into recovery", round)
			}
			prior = full
		}
	})
}

func TestRequireIsolatedRecoveryPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		set := d.Set()
		ctx := t.Context()
		must(t, run.rec.Client.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: "deepseek-decode"}, set))
		must(t, unstructured.SetNestedField(set.Object, "RecreateGroupOnPodRestart", "spec", "leaderWorkerTemplate", "restartPolicy"))
		must(t, run.rec.Client.Update(ctx, set))
		result := run.until("RecoveryUnsupported")
		if result.State.Pending != nil || len(run.calls) > 0 {
			t.Fatal("unsafe workload received a recovery action")
		}
		for _, original := range run.pods {
			pod := &corev1.Pod{}
			must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(original), pod))
			if pod.ResourceVersion != original.ResourceVersion {
				t.Fatal("unsafe workload received Pod writes")
			}
		}
	})
}

func TestReplacementDuringDrain(t *testing.T) {
	for _, timing := range []string{"before-close", "after-shrink", "unscheduled", "assigned", "terminating"} {
		t.Run(timing, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				drain := run.until(r.Drain)
				victim := run.pods[3]
				waitForGate := func() {
					t.Helper()
					calls := len(run.calls)
					run.until("AwaitingDrain")
					if len(run.calls) != calls {
						t.Fatal("sent a command before gate proof")
					}
					for _, m := range drain.State.Admitted {
						pod := &corev1.Pod{}
						must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(run.pods[m.Slot]), pod))
						if pod.Annotations[d.Ports] != "" {
							t.Fatalf("slot %d still advertised", m.Slot)
						}
					}
				}
				if timing == "terminating" {
					old := &corev1.Pod{}
					key := client.ObjectKeyFromObject(victim)
					must(t, run.rec.Reader.Get(t.Context(), key, old))
					old.Finalizers = []string{"example.org/hold"}
					must(t, run.rec.Client.Update(t.Context(), old))
					must(t, run.rec.Client.Delete(t.Context(), old))
					waitForGate()
					must(t, run.rec.Reader.Get(t.Context(), key, old))
					old.Finalizers = nil
					must(t, run.rec.Client.Update(t.Context(), old))
				} else {
					must(t, run.rec.Client.Delete(t.Context(), victim))
				}
				replace := func() *corev1.Pod {
					next := victim.DeepCopy()
					next.UID = "early"
					next.ResourceVersion = ""
					next.Status.ContainerStatuses[0].ContainerID = "early-container"
					if timing == "unscheduled" || timing == "assigned" {
						next.Status = corev1.PodStatus{Phase: corev1.PodPending}
					}
					if timing == "assigned" {
						next.Spec.NodeName = "node"
					}
					must(t, run.rec.Client.Create(t.Context(), next))
					run.standby = true
					run.instance[3] = ""
					return next
				}
				var early *corev1.Pod
				if timing != "after-shrink" {
					early = replace()
				}
				start := func() {
					early.Status = *victim.Status.DeepCopy()
					early.Status.ContainerStatuses[0].ContainerID = "early-container"
					must(t, run.rec.Client.Status().Update(t.Context(), early))
				}
				if timing == "assigned" {
					waitForGate()
					start()
				}
				serving := run.until("ServiceVerified")
				if len(serving.State.Admitted) != 3 || serving.State.Excluded == nil ||
					serving.State.Excluded.Pod.UID != drain.State.Admitted[drain.State.Pending.Removing].Pod.UID {
					t.Fatal("lost original victim")
				}
				switch timing {
				case "after-shrink":
					replace()
				case "unscheduled":
					start()
				}
				full := run.until("AllMembersServing")
				if full.State.Admitted[3].Pod.UID != "early" {
					t.Fatal("new Pod not retained")
				}
			})
		})
	}
}

func TestReducedServiceWhileWorkerIsReplaced(t *testing.T) {
	for _, stage := range []string{"terminating", "pending", "starting", "advertised", "survivor"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				ctx := t.Context()
				run.until("AllMembersServing")
				run.fail()
				reduced := run.until("ServiceVerified")
				victim := &corev1.Pod{}
				must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[3]), victim))
				if stage == "terminating" {
					victim.Finalizers = []string{"example.org/hold"}
					must(t, run.rec.Client.Update(ctx, victim))
					run.until("Replace")
					run.tick()
				} else {
					run.createReplacement(stage)
				}
				count := len(run.calls)
				group := run.tick()
				if len(run.calls) != count || group.State.RouteID != reduced.State.RouteID {
					t.Fatal("changed the route or started growth")
				}
				if stage == "advertised" || stage == "survivor" {
					if !meta.IsStatusConditionTrue(group.State.Conditions, "Blocked") ||
						meta.IsStatusConditionTrue(group.State.Conditions, "Available") {
						t.Fatal("unsafe topology reported as serving")
					}
					return
				}
				if why(group, "Blocked") != "ReplacingWorker" || why(group, "Available") != "Degraded" ||
					!meta.IsStatusConditionTrue(group.State.Conditions, "Available") ||
					!meta.IsStatusConditionFalse(group.State.Conditions, "FullCapacity") {
					t.Fatalf("lost service during %s: %s %s", stage, why(group, "Blocked"), why(group, "Available"))
				}
			})
		})
	}
}

func (run *flow) createReplacement(stage string) {
	t, ctx := run.t, run.t.Context()
	run.until("ReplacingWorker")
	next := run.pods[3].DeepCopy()
	next.ResourceVersion = ""
	next.UID = "replacement"
	next.Status.ContainerStatuses[0].ContainerID = "worker-container"
	if stage != "starting" {
		next.Status = corev1.PodStatus{Phase: corev1.PodPending}
	} else {
		run.instance[3] = ""
		run.starting = true
	}
	if stage == "advertised" {
		next.Annotations[d.Ports] = "8200"
	}
	must(t, run.rec.Client.Create(ctx, next))
	if stage == "survivor" {
		member := &corev1.Pod{}
		must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[2]), member))
		member.Status.Phase = corev1.PodPending
		must(t, run.rec.Client.Status().Update(ctx, member))
	}
}

func TestWithdrawUnrecoverableGroup(t *testing.T) {
	for _, reason := range []string{"LeaderLost", "MultipleFailures"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				before := run.until("AllMembersServing")

				if reason == "LeaderLost" {
					run.state[0] = "dead"
				} else {
					run.state[1], run.state[2] = "dead", "dead"
				}
				var group *r.Replica
				for range 16 {
					group = run.tick()
				}
				status := &group.State
				if !meta.IsStatusConditionTrue(status.Conditions, "Blocked") || why(group, "Blocked") != reason || status.RouteID != "" ||
					status.Pending != nil || status.GrowthClaim != "" || len(run.calls) != 0 ||
					!meta.IsStatusConditionFalse(status.Conditions, "Available") ||
					!slices.Equal(status.Admitted, before.State.Admitted) {
					t.Fatalf("unsafe hold: %v route=%q calls=%v", status.Conditions, status.RouteID, run.calls)
				}
				for _, old := range run.pods {
					pod := &corev1.Pod{}
					must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(old), pod))
					if pod.UID != old.UID || pod.Annotations[d.Ports] != "" ||
						!gate.ClosedFor(pod.Annotations[d.GateID], group.UID, pod.UID) {
						t.Errorf("still routing %s", pod.Name)
					}
				}
			})
		})
	}
}

func TestSecondLossDuringWithdrawal(t *testing.T) {
	for _, stage := range []string{"draining", "replacing", "reserved", "admitted"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				var before *r.Replica
				wantClaim := ""
				switch stage {
				case "draining":
					run.until(r.Drain)
					before = run.tick()
					pod := &corev1.Pod{}
					must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(run.pods[0]), pod))
					if pod.Annotations[d.Ports] != "" || !gate.ClosedFor(pod.Annotations[d.GateID], before.UID, pod.UID) {
						t.Fatal("expected a partially completed drain")
					}
				case "replacing":
					before = run.until("ReplacingWorker")
				case "reserved", "admitted":
					run.until("ReplacingWorker")
					run.addStandby("standby")
					before = run.until(r.Reserve)
					if stage == "admitted" {
						before = run.until(r.Drain)
						wantClaim = api.GrowthAdmitted
					}
				}
				calls := len(run.calls)
				run.state[1] = "dead"
				if before.State.GrowthClaim != "" {
					// Confirm the loss before the next reconcile can change the claim.
					time.Sleep(3 * time.Second)
				}
				withdraw := run.until(r.Withdraw)
				if claim := withdraw.State.GrowthClaim; claim != wantClaim {
					t.Fatalf("unexpected growth claim during withdrawal: %q", claim)
				}
				if withdraw.State.Pending.OfferID != before.State.RouteID ||
					stage == "draining" && withdraw.State.DrainID != before.State.Pending.ID {
					t.Fatal("lost authority to close partially drained Pods")
				}
				run.until("RouteRevoked")
				held := run.until("MultipleFailures")
				if len(run.calls) != calls || held.State.Pending != nil || held.State.GrowthClaim != "" ||
					held.State.LastCommandID != before.State.LastCommandID || held.State.RouteID != "" {
					t.Fatal("unrepairable fault started a repair or retained a growth claim")
				}
				for _, member := range held.State.Admitted {
					pod := &corev1.Pod{}
					must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(run.pods[member.Slot]), pod))
					if pod.Annotations[d.Ports] != "" ||
						pod.Annotations[d.GateID] != gate.Stamp(held.UID, held.State.DrainID, member.Pod.UID, false) {
						t.Fatalf("member %s was left open", pod.Name)
					}
				}
			})
		})
	}
}

func TestEmergencyShrinkWhileAnotherReplicaGrows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		initial := run.until("AllMembersServing")
		release := run.occupy(initial)
		defer release()
		run.fail()
		reduced := run.until("ServiceVerified")
		if len(reduced.State.Admitted) != 3 || reduced.State.RouteID == "" || len(run.calls) != 6 ||
			!meta.IsStatusConditionTrue(reduced.State.Conditions, "Available") {
			t.Fatal("failed replica waited behind unrelated planned growth")
		}
	})
}

func TestSecondLossDuringPause(t *testing.T) {
	for _, stage := range []string{r.Pause, "CommandIssued", r.ScaleDown} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				before := run.until(stage)
				n := len(run.calls)
				run.state[1] = "dead"
				run.until("MultipleFailures")
				after := run.tick()
				if stage == "CommandIssued" {
					if after.State.Pending == nil || !after.State.Pending.Issued || after.State.Pending.ID != before.State.Pending.ID ||
						after.State.RouteID != "" || len(run.calls) != n {
						t.Fatal("lost an outstanding pause")
					}
					return
				}
				if after.State.GrowthClaim != "" || after.State.Pending != nil || after.State.RouteID != "" ||
					after.State.DrainID == "" || after.State.DrainID != before.State.DrainID || len(run.calls) != n {
					t.Fatal("failed to release a drained group before resize", after.State)
				}
				run.state[1], run.state[3] = "healthy", "healthy"
				for range 4 {
					g := run.tick()
					if g.State.RouteID != "" || g.State.Pending != nil || len(run.calls) != n {
						t.Fatal("reopened revoked replica")
					}
				}
			})
		})
	}
}

func TestAmbiguousShrinkKeepsItsCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.until(r.ScaleDown)
		run.inhibit = true
		issued := run.tick()
		if !issued.State.Pending.Issued || issued.State.Pending.Kind != r.ScaleDown {
			t.Fatal("expected an issued shrink")
		}
		n := len(run.calls)
		run.state[1] = "dead"
		time.Sleep(2 * time.Minute)
		for range 4 {
			held := run.tick()
			if held.State.Pending == nil || held.State.Pending.ID != issued.State.Pending.ID || !held.State.Pending.Issued ||
				held.State.RouteID != "" || len(run.calls) != n || held.State.GrowthClaim != "" {
				t.Fatal("forgot ambiguous shrink")
			}
		}
	})
}

func (run *flow) occupy(initial *r.Replica) func() {
	t := run.t
	t.Helper()
	ctx := t.Context()
	other := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: initial.Namespace}, Spec: initial.Spec}
	must(t, run.rec.Client.Create(ctx, other))
	other.Status.Replicas = []api.ReplicaStatus{{GrowthClaim: api.GrowthAdmitted}}
	must(t, run.rec.Client.Status().Update(ctx, other))
	return func() {
		other.Status.Replicas = nil
		must(t, run.rec.Client.Status().Update(ctx, other))
	}
}

func TestGrowthWaitsWithoutInterruptingReducedService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		serving := run.until("ReplacingWorker")
		release := run.occupy(serving)
		run.addStandby("ready")
		held := run.until("GrowthLimitReached")
		if held.State.RouteID == "" || held.State.RouteID != serving.State.RouteID || held.State.DrainID != "" ||
			!meta.IsStatusConditionTrue(held.State.Conditions, "Available") || len(run.calls) != 6 {
			t.Fatal("interrupted service before growth admission", held.State)
		}
		release()
		run.until("AllMembersServing")
	})
}

func TestSecondLossDuringServiceCheck(t *testing.T) {
	for _, stage := range []string{r.Verify, r.Resume} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := newFlow(t)
				run.until("AllMembersServing")
				run.fail()
				before := run.until(stage)
				calls := len(run.calls)
				if before.State.LastCommandID == "" || before.State.Excluded == nil || before.State.GrowthClaim != "" {
					t.Fatal("expected a committed shrink without a growth claim")
				}
				run.state[1] = "dead"
				if stage == r.Resume {
					run.until("OfferWithdrawn")
				}
				run.until("MultipleFailures")
				after := run.tick()
				if after.State.Pending != nil || after.State.GrowthClaim != "" || after.State.RouteID != "" ||
					after.State.DrainID == "" || after.State.LastCommandID != before.State.LastCommandID || len(run.calls) != calls {
					t.Fatal("second loss during verification retained a growth claim or attempted a repair")
				}
				for _, member := range after.State.Admitted {
					pod := &corev1.Pod{}
					must(t, run.rec.Reader.Get(t.Context(), client.ObjectKeyFromObject(run.pods[member.Slot]), pod))
					if pod.Annotations[d.Ports] != "" || !gate.ClosedFor(pod.Annotations[d.GateID], after.UID, pod.UID) {
						t.Fatal("left a provisional route open")
					}
				}
			})
		})
	}
}

type throttledSource struct{ enginegroup.Source }

func (throttledSource) Inspect(context.Context, *r.Replica) (*r.Topology, error) {
	return nil, apierrors.NewTooManyRequests("try later", 1)
}

type unavailablePolicy struct{ client.Reader }

func (u unavailablePolicy) Get(ctx context.Context, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
	if _, ok := object.(*corev1.ConfigMap); ok {
		return apierrors.NewServiceUnavailable("read failed")
	}
	return u.Reader.Get(ctx, key, object, opts...)
}

func TestOpeningSurvivesReadErrorsAndPolicyReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		initial := run.until(r.Resume)
		run.tick()
		ctx := t.Context()
		for _, policy := range []bool{false, true} {
			rec := run.rec
			reader, source := rec.Reader, rec.Source
			if policy {
				rec.Reader = unavailablePolicy{reader}
			} else {
				rec.Source = throttledSource{source}
			}
			_, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
			rec.Reader, rec.Source = reader, source
			if policy != (err != nil) {
				t.Fatalf("only shared policy failures should back off the LWS key: %v", err)
			}
			group := run.read()
			if group.State.Pending == nil || group.State.Pending.ID != initial.State.Pending.ID {
				t.Fatal("read failure changed offer")
			}
		}
		cm := &corev1.ConfigMap{}
		must(t, run.rec.Reader.Get(ctx, client.ObjectKey{Namespace: run.key.Namespace, Name: r.ConfigName}, cm))
		cm.Data["observationInterval"] = "4s"
		must(t, run.rec.Client.Update(ctx, cm))
		serving := run.until("AllMembersServing")
		if serving.State.RouteID != initial.State.Pending.ID {
			t.Fatal("valid reload retracted the offer")
		}
		cm.Annotations = map[string]string{"note": "no semantic change"}
		must(t, run.rec.Client.Update(ctx, cm))
		if next := run.tick(); next.ResourceVersion != serving.ResourceVersion {
			t.Fatal("metadata-only reload wrote status")
		}
	})
}

func (run *flow) setMode(group *r.Replica, mode string) {
	run.t.Helper()
	parent, ctx := d.Parent(), run.t.Context()
	key := client.ObjectKey{Namespace: run.key.Namespace, Name: group.Spec.Set.Name}
	must(run.t, run.rec.Reader.Get(ctx, key, parent))
	parent.SetAnnotations(map[string]string{d.ModeKey: mode, d.ModelKey: "model"})
	must(run.t, run.rec.Client.Update(ctx, parent))
}

func TestSuspendAfterLaunch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newGrowth(t)
		start := run.until(r.ScaleUp)
		id := start.State.Pending.ID
		run.until("CommandIssued")
		run.tick()
		if run.standby || run.instance[3] != id {
			t.Fatal("expected a launched replacement")
		}
		calls := len(run.calls)
		run.setMode(start, api.Observe)
		run.until("RecoveryPaused")
		held := run.tick().State
		if held.Pending == nil || held.Pending.ID != id || !held.Pending.Issued || held.GrowthClaim != api.GrowthAdmitted ||
			held.RouteID != "" || !meta.IsStatusConditionTrue(held.Conditions, "Blocked") || len(run.calls) != calls {
			t.Fatal("suspended growth lost its claim or changed traffic")
		}
		run.setMode(start, api.Recover)
		after := run.until("AllMembersServing")
		if after.State.LastCommandID != id || after.State.GrowthClaim != "" || len(run.calls) != calls {
			t.Fatal("resuming a completed launch must consume its receipt without replay")
		}
	})
}

func TestLiveEnrollmentOverridesPriorObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		initial := run.until("AllMembersServing")
		if initial.Status.Mode != api.Recover {
			t.Fatal("missing recovery mode")
		}
		ctx := t.Context()
		run.setMode(initial, api.Observe)
		healthy := run.until("ObserveOnly")
		if why(healthy, "Available") != "Healthy" || healthy.State.RouteID != initial.State.RouteID {
			t.Fatal("lost access to the admitted ranks")
		}
		prior, err := run.rec.Source.Inspect(ctx, healthy)
		must(t, err)
		if prior.Target.Recover || prior.Target.Endpoints[3].ReadInstance == "" {
			t.Fatal("admitted observations must be read only")
		}
		changed := &r.Replica{EngineGroup: healthy.EngineGroup, State: *healthy.State.DeepCopy()}
		changed.State.Admitted[3].RestartCount++
		fresh, err := run.rec.Source.Inspect(ctx, changed)
		must(t, err)
		if fresh.Target.Same(&prior.Target) || fresh.Target.Endpoints[3].ReadInstance != "" ||
			fresh.Target.Endpoints[0].ReadInstance == "" {
			t.Fatal("read access followed a changed container")
		}
		run.fail()
		time.Sleep(3 * time.Second) // next external observation interval
		observed := run.until("ObserveOnly")
		if observed.Status.Mode != api.Observe || observed.Spec != initial.Spec ||
			!slices.Equal(observed.State.Faulted, []int32{3}) || len(run.calls) > 0 || observed.State.Pending != nil {
			t.Fatal("prior mode authorized a repair")
		}
		run.setMode(initial, api.Recover)
		resumed := run.until("ServiceVerified")
		if resumed.UID != initial.UID || resumed.Status.Mode != api.Recover || len(resumed.State.Admitted) != 3 {
			t.Fatal("live enrollment did not recover the same replica")
		}
	})
}

func TestConditionSummary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		group := &api.EngineGroup{}
		must(t, run.rec.Reader.Get(t.Context(), run.key, group))
		group.Generation = 1
		must(t, run.rec.Client.Update(t.Context(), group))
		first := run.until("ServiceVerified")
		ready := run.until("AllMembersServing")
		a, b := first.State.Conditions, ready.State.Conditions
		for _, kind := range []string{"Available", "FullCapacity", "Blocked"} {
			initial, current := meta.FindStatusCondition(a, kind), meta.FindStatusCondition(b, kind)
			if initial == nil || current == nil || current.ObservedGeneration != 1 ||
				initial.Status != current.Status || !initial.LastTransitionTime.Equal(&current.LastTransitionTime) {
				t.Fatalf("spurious transition or stale condition %s: %v -> %v", kind, initial, current)
			}
		}
		if !meta.IsStatusConditionTrue(b, "Available") || !meta.IsStatusConditionTrue(b, "FullCapacity") ||
			!meta.IsStatusConditionFalse(b, "Blocked") {
			t.Fatal("verified replica missing a serving condition")
		}
		var status map[string]any
		data, err := json.Marshal(ready.State)
		must(t, err)
		must(t, json.Unmarshal(data, &status))
		for _, field := range []string{"phase", "reason", "health", "observedGeneration"} {
			if _, duplicate := status[field]; duplicate {
				t.Errorf("duplicate status field %s", field)
			}
		}
	})
}

func TestDepartedWorkerRevokesOnlyTheRecordedOffer(t *testing.T) {
	for _, stage := range []string{
		"missing", "pending", "running", "reduced", "restarted", "terminating", "stopped", "leader-stopped", "pair", "partial-drain",
	} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				run := newFlow(t)
				before := run.until("AllMembersServing")
				if stage == "reduced" {
					run.fail()
					before = run.until("ReplacingWorker")
				}
				if stage == "partial-drain" {
					run.fail()
					before = run.until(r.Drain)
					run.tick()
				}
				calls := len(run.calls)
				pod := run.pods[2].DeepCopy()
				switch stage {
				case "terminating":
					must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(pod), pod))
					pod.Finalizers = []string{"example.org/hold"}
					must(t, run.rec.Client.Update(ctx, pod))
					must(t, run.rec.Client.Delete(ctx, pod))
				case "pair":
					must(t, run.rec.Client.Delete(ctx, run.pods[1]))
					must(t, run.rec.Client.Delete(ctx, pod))
				case "stopped", "leader-stopped":
					if stage == "leader-stopped" {
						pod = run.pods[0].DeepCopy()
					}
					must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(pod), pod))
					pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
					must(t, run.rec.Client.Status().Update(ctx, pod))
				case "restarted":
					must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(pod), pod))
					pod.Status.ContainerStatuses[0].ContainerID = "restarted"
					pod.Status.ContainerStatuses[0].RestartCount++
					must(t, run.rec.Client.Status().Update(ctx, pod))
				default:
					must(t, run.rec.Client.Delete(ctx, pod))
					if stage != "missing" && stage != "partial-drain" {
						pod.ResourceVersion, pod.UID = "", "unexpected"
						pod.Status.ContainerStatuses[0].ContainerID = "unexpected"
						if stage == "pending" {
							pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
						}
						must(t, run.rec.Client.Create(ctx, pod))
					}
				}
				run.setMode(before, api.Observe)
				if held := run.tick(); held.State.RouteID != before.State.RouteID ||
					held.State.Pending != nil && held.State.Pending.Kind == r.Withdraw {
					t.Fatal("observation withdrew the route")
				}
				run.setMode(before, api.Recover)
				closing := run.tick()
				if a := closing.State.Pending; a == nil || a.Kind != r.Withdraw || a.OfferID != before.State.RouteID {
					t.Fatalf("old route remains advertised: %s", why(closing, "Blocked"))
				}
				if stage == "partial-drain" && closing.State.DrainID != before.State.Pending.ID {
					t.Fatal("lost the previous drain identity")
				}
				run.tick()
				closed := run.tick()
				switch stage {
				case "restarted", "terminating", "stopped", "leader-stopped":
					if closed.State.RouteID != "" || closed.State.GrowthClaim != "" || why(run.tick(), "Blocked") != "MemberChanged" {
						t.Fatal("lost the cause of the withdrawn route")
					}
				default:
					if a := closed.State.Pending; a == nil || a.Kind != r.Withdraw || a.ID != closing.State.Pending.ID ||
						closed.State.RouteID != before.State.RouteID || closed.Status.AvailableReplicas != 0 {
						t.Fatal("missing or replaced Pod acknowledged the original gate")
					}
				}
				if len(run.calls) != calls ||
					closed.State.LastCommandID != before.State.LastCommandID || !slices.Equal(closed.State.Admitted, before.State.Admitted) {
					t.Fatal("unproven loss authorized a resize")
				}
				for _, member := range before.State.Admitted {
					if member.Slot == 2 && (stage == "missing" || stage == "partial-drain") ||
						stage == "pair" && (member.Slot == 1 || member.Slot == 2) {
						continue
					}
					current := &corev1.Pod{}
					must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[member.Slot]), current))
					want := gate.Stamp(closed.UID, closing.State.Pending.ID, member.Pod.UID, false)
					if current.UID != member.Pod.UID {
						want = ""
					}
					if current.Annotations[d.Ports] != "" || current.Annotations[d.GateID] != want {
						t.Errorf("wrong gate at slot %d", member.Slot)
					}
				}
			})
		})
	}
}

func TestLeaderLossWhileWaitingForStandby(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		run.fail()
		run.createReplacement("starting")
		time.Sleep(4 * time.Minute)
		held := run.until("ReplacementTimedOut")
		if !meta.IsStatusConditionTrue(held.State.Conditions, "Available") {
			t.Fatal("lost the verified route while waiting")
		}
		run.state[0] = "dead"
		run.until("RouteRevoked")
		if reason := why(run.tick(), "Blocked"); reason != "LeaderLost" {
			t.Fatalf("standby masked the terminal leader: %s", reason)
		}
	})
}

func TestWithdrawalCannotOverwriteAnotherOffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		before := run.until("AllMembersServing")
		ctx := t.Context()
		run.state[0] = "dead"
		run.until(r.Withdraw)
		pod := &corev1.Pod{}
		key := client.ObjectKeyFromObject(run.pods[2])
		must(t, run.rec.Reader.Get(ctx, key, pod))
		stamp := pod.Annotations[d.GateID]
		pod.Annotations[d.GateID] = "foreign"
		must(t, run.rec.Client.Update(ctx, pod))
		held := run.tick()
		if !meta.IsStatusConditionTrue(held.State.Conditions, "Blocked") || why(held, "Blocked") != "RoutingChanged" ||
			held.State.Pending == nil || held.State.Pending.OfferID != before.State.RouteID {
			t.Fatal("withdrawal conflict lost the recorded offer")
		}
		must(t, run.rec.Reader.Get(ctx, client.ObjectKeyFromObject(run.pods[0]), pod))
		if pod.Annotations[d.Ports] != "" {
			t.Fatal("conflict left a matching offer advertised")
		}
		must(t, run.rec.Reader.Get(ctx, key, pod))
		if pod.Annotations[d.GateID] != "foreign" || pod.Annotations[d.Ports] != "8200" {
			t.Fatal("overwrote a different route")
		}
		pod.Annotations[d.GateID] = stamp
		must(t, run.rec.Client.Update(ctx, pod))
		run.until("RouteRevoked")
	})
}

func TestLeaderReplacementFencesOldWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		initial := run.until("AllMembersServing")
		ctx := t.Context()
		store := run.rec.Client
		next := leader(0)
		next.UID = "replacement-leader"
		must(t, store.Delete(ctx, run.pods[0]))
		must(t, store.Create(ctx, next))
		pending := run.until("Retiring")
		if pending.State.LeaderPodUID != initial.State.LeaderPodUID || pending.State.RouteID != initial.State.RouteID {
			t.Fatal("reused an old checkpoint")
		}
		run.tick()
		must(t, store.Get(ctx, client.ObjectKeyFromObject(next), next))
		if next.Annotations[d.GateID] != "" {
			t.Fatal("old withdrawal touched the replacement leader")
		}
		for _, pod := range run.pods[1:] {
			must(t, store.Get(ctx, client.ObjectKeyFromObject(pod), pod))
			if pod.Annotations[d.Ports] != "" {
				t.Fatal("old worker left published")
			}
			must(t, store.Delete(ctx, pod))
		}
		held := run.tick()
		if held.State.LeaderPodUID != initial.State.LeaderPodUID || held.State.Retirement == nil {
			t.Fatal("a replacement UID was treated as process exit")
		}
		run.attestIsolation(held)
		_, err := run.rec.Reconcile(ctx, ctrl.Request{NamespacedName: run.key})
		must(t, err)
		successor := run.tick()
		if successor.UID != initial.UID || successor.State.LeaderPodUID != next.UID || r.Checkpointed(&successor.State) {
			t.Fatal("new leader inherited the old route or command")
		}
	})
}

func TestScalingPreservesVerifiedService(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		first := run.until("AllMembersServing")
		set := d.Set()
		ctx := t.Context()
		must(t, run.rec.Client.Get(ctx, run.key, set))
		must(t, unstructured.SetNestedField(set.Object, int64(3), "spec", "replicas"))
		must(t, run.rec.Client.Update(ctx, set))
		healthy := run.tick()
		if healthy.State.RouteID != first.State.RouteID || healthy.Status.AvailableReplicas != 1 ||
			!meta.IsStatusConditionTrue(healthy.Status.Conditions, "Available") ||
			!meta.IsStatusConditionFalse(healthy.Status.Conditions, "FullCapacity") ||
			!meta.IsStatusConditionFalse(healthy.State.Conditions, "Blocked") {
			t.Fatalf("scale-up hid a verified route: %+v", healthy.Status.Conditions)
		}
		run.fail()
		for range 6 {
			group := run.tick()
			if len(run.calls) != 0 || group.State.Pending != nil || group.State.RouteID != first.State.RouteID {
				t.Fatal("started a repair before LWS status caught up")
			}
		}
		if g := run.read(); why(g, "Blocked") != "WaitingForWorkload" ||
			!meta.IsStatusConditionFalse(g.State.Conditions, "Available") {
			t.Fatal("claimed availability while the failed replica waits for LWS status")
		}
		for _, k := range []string{"replicas", "updatedReplicas"} {
			must(t, unstructured.SetNestedField(set.Object, int64(3), "status", k))
		}
		must(t, run.rec.Client.Update(ctx, set))
		if next := run.tick(); why(next, "Blocked") != r.Drain {
			t.Fatal("discarded terminal observations while the LWS was scaling")
		}
	})
}

func newRollingFlow(t *testing.T, standalone bool) *flow {
	t.Helper()
	run := newFlow(t, func(set *unstructured.Unstructured) {
		if standalone {
			set.SetOwnerReferences(nil)
			set.SetLabels(nil)
			set.SetAnnotations(map[string]string{d.ModeKey: api.Recover, d.RoleKey: "decode", d.ModelKey: "model"})
		}
		must(t, unstructured.SetNestedField(set.Object, int64(2), "spec", "replicas"))
		must(t, unstructured.SetNestedField(set.Object, int64(2), "status", "replicas"))
	})
	run.instance = [4]string{}
	ctx := t.Context()
	store := run.rec.Client
	lead := run.pods[0]
	must(t, store.Get(ctx, client.ObjectKeyFromObject(lead), lead))
	lead.Labels[appsv1.StatefulSetRevisionLabel] = "leaders-new"
	must(t, store.Update(ctx, lead))
	return run
}

func (run *flow) targetRevision(generation int64, revision string, size int32, template string) {
	t := run.t
	t.Helper()
	ctx := t.Context()
	store := run.rec.Client
	sts := &appsv1.StatefulSet{}
	must(t, store.Get(ctx, run.key, sts))
	sts.Generation = 2
	sts.Spec.Replicas = &size
	sts.Spec.Template.Labels = map[string]string{d.RevisionLabel: template}
	must(t, store.Update(ctx, sts))
	sts.Status.ObservedGeneration = generation
	sts.Status.UpdateRevision = revision
	must(t, store.Status().Update(ctx, sts))
}

func TestManagedLWSWaitsForFullRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newRollingFlow(t, false)
		run.targetRevision(2, "leaders-new", 2, "v2")
		if g := run.tick(); why(g, "Blocked") != "WaitingForWorkload" || g.State.Pending != nil || len(run.calls) > 0 {
			t.Fatal("started an in-place rollout for a DisaggregatedSet-owned LWS")
		}
	})
}

func TestRollingUpdateStartsNewRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newRollingFlow(t, true)
		ctx := t.Context()
		store := run.rec.Client
		wait := func() {
			t.Helper()
			if g := run.tick(); why(g, "Blocked") != "WaitingForWorkload" || g.State.Pending != nil || len(run.calls) > 0 {
				t.Fatal("started an unsettled revision")
			}
		}
		run.targetRevision(1, "leaders-new", 2, "v2")
		wait()
		run.targetRevision(2, "leaders-old", 2, "v2")
		wait()
		run.targetRevision(2, "leaders-new", 3, "v2")
		wait()
		run.targetRevision(2, "leaders-new", 2, "v3")
		wait()
		run.targetRevision(2, "leaders-new", 2, "v2")
		size := func(n int64) {
			t.Helper()
			set := d.Set()
			must(t, store.Get(ctx, run.key, set))
			must(t, unstructured.SetNestedField(set.Object, n, "status", "replicas"))
			must(t, store.Update(ctx, set))
		}
		size(3)
		wait()
		size(2)
		run.until(r.Bootstrap)
		run.until(r.Resume)
		run.targetRevision(2, "leaders-next", 2, "v3")
		if g := run.tick(); why(g, "Blocked") != "WaitingForWorkload" || g.State.RouteID != "" {
			t.Fatal("published a superseded revision")
		}
		for _, pod := range run.pods {
			must(t, store.Get(ctx, client.ObjectKeyFromObject(pod), pod))
			if pod.Annotations[d.Ports] != "" {
				t.Fatal("opened a gate after a revision change")
			}
		}
		run.targetRevision(2, "leaders-new", 2, "v2")
		full := run.until("AllMembersServing")
		if full.Status.AvailableReplicas != 1 || len(run.calls) != 4 || run.privatePins != 4 || run.publicPins != 4 ||
			!meta.IsStatusConditionFalse(full.Status.Conditions, "FullCapacity") {
			t.Fatal("the current revision should serve while the rest of the rollout waits")
		}
		run.fail()
		small := run.until("ServiceVerified")
		if len(small.State.Admitted) != 3 || small.Status.AvailableReplicas != 1 {
			t.Fatal("the updated replica could not recover while the rollout was in progress")
		}
	})
}

func TestPollWithoutPodEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := newFlow(t)
		run.until("AllMembersServing")
		poll := func(reason string, delay time.Duration) {
			t.Helper()
			result, err := run.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: run.key})
			must(t, err)
			if got := why(run.read(), "Blocked"); got != reason || result.RequeueAfter != delay {
				t.Fatalf("got %s and %s, want %s and %s", got, result.RequeueAfter, reason, delay)
			}
			time.Sleep(result.RequeueAfter)
		}
		poll("AllMembersServing", 3*time.Second)
		run.fail()
		poll("ConfirmingTerminalMember", 500*time.Millisecond)
		// Elapsed time across a handover cannot confirm a single sample.
		time.Sleep(2 * time.Second)
		old := run.rec
		run.rec = &enginegroup.Reconciler{
			Client: old.Client, Reader: old.Reader, Namespace: old.Namespace, Source: old.Source,
			Engine: old.Engine, Traffic: old.Traffic, Ops: old.Ops, Enabled: old.Enabled, Timeout: old.Timeout,
		}
		for range 4 {
			poll("ConfirmingTerminalMember", 500*time.Millisecond)
		}
		poll("Drain", 500*time.Millisecond)
		if len(run.calls) != 0 || run.read().State.Pending.Kind != r.Drain {
			t.Fatal("expected a durable drain intent before any command")
		}
	})
}
