// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// TB is the part of testing.TB the harness uses. It accepts both *testing.T
// and Ginkgo's GinkgoT().
type TB interface {
	Helper()
	Fatalf(format string, args ...any)
	Logf(format string, args ...any)
	Failed() bool
}

const activePortsAnnotation = "llm-d.ai/active-ports"

var placeholder = regexp.MustCompile(`\$\{([A-Z_][A-Z0-9_]*)\}`)

var allowedVariables = []string{
	"NAMESPACE", "VLLM_IMAGE", "IRO_IMAGE", "LWS_NAME", "RANKS", "API_PORT",
	"RPC_PORT", "MODEL", "IMAGE_PULL_SECRET", "MODEL_CACHE_PVC", "SRIOV_NETWORK",
	"GPU_RESOURCE", "RDMA_RESOURCE", "SRIOV_RESOURCE",
}

// Env is one deployed e2e group and the cluster access used to assert on it.
type Env struct {
	Config           *Config
	Kube             *Kube
	CreatedNamespace bool
}

// Setup creates the namespace when needed, renders the base fixtures and
// applies them. The caller waits for the group to serve before injecting a
// fault and calls Cleanup when the suite ends.
func Setup(ctx context.Context, tb TB, config *Config) *Env {
	tb.Helper()
	if err := config.Validate(); err != nil {
		tb.Fatalf("e2e config: %v", err)
	}
	kube, err := NewKube(config)
	if err != nil {
		tb.Fatalf("e2e kube client: %v", err)
	}
	created, err := kube.EnsureNamespace(ctx, config.Namespace)
	if err != nil {
		tb.Fatalf("e2e namespace: %v", err)
	}
	env := &Env{Config: config, Kube: kube, CreatedNamespace: created}
	if !config.ApplyFixtures {
		if created {
			if deleteErr := kube.DeleteNamespace(ctx, config.Namespace); deleteErr != nil {
				tb.Logf("delete missing namespace %s: %v", config.Namespace, deleteErr)
			}
			tb.Fatalf("e2e namespace %s does not exist", config.Namespace)
		}
		return env
	}
	if err := checkFixturePrerequisites(ctx, kube, config); err != nil {
		if created {
			if deleteErr := kube.DeleteNamespace(ctx, config.Namespace); deleteErr != nil {
				tb.Logf("delete incomplete namespace %s: %v", config.Namespace, deleteErr)
			}
		}
		tb.Fatalf("e2e fixtures preflight: %v", err)
	}
	if err := env.applyFixtures(ctx); err != nil {
		tb.Fatalf("e2e fixtures: %v", err)
	}
	if err := kube.RolloutStatus(ctx, config.IRONamespace, config.IRODeployment, 5*time.Minute); err != nil {
		tb.Fatalf("e2e IRO rollout: %v", err)
	}
	return env
}

// applyFixtures renders and applies the LWS and IRO manifests.
func (env *Env) applyFixtures(ctx context.Context) error {
	values := env.templateValues()
	for _, name := range []string{"lws.yaml", "iro.yaml"} {
		raw, err := readArtifact(name)
		if err != nil {
			return err
		}
		rendered := Render(raw, values, allowedVariables)
		if output, err := env.Kube.Apply(ctx, []byte(rendered)); err != nil {
			return fmt.Errorf("apply %s: %w: %s", name, err, output)
		}
	}
	return nil
}

func checkFixturePrerequisites(ctx context.Context, kube *Kube, config *Config) error {
	if err := kube.CheckSecret(ctx, config.Namespace, config.PullSecret); err != nil {
		return err
	}
	return kube.CheckPVC(ctx, config.Namespace, config.ModelCachePVC)
}

func (env *Env) templateValues() map[string]string {
	config := env.Config
	return map[string]string{
		"NAMESPACE":         config.Namespace,
		"VLLM_IMAGE":        config.VLLMImage,
		"IRO_IMAGE":         config.IROImage,
		"LWS_NAME":          config.LWSName,
		"RANKS":             strconv.Itoa(config.Ranks),
		"API_PORT":          strconv.Itoa(config.APIPort),
		"RPC_PORT":          strconv.Itoa(config.RPCPort),
		"MODEL":             config.Model,
		"IMAGE_PULL_SECRET": config.PullSecret,
		"MODEL_CACHE_PVC":   config.ModelCachePVC,
		"SRIOV_NETWORK":     config.SRIOVNetwork,
		"GPU_RESOURCE":      config.GPUResource,
		"RDMA_RESOURCE":     config.RDMAResource,
		"SRIOV_RESOURCE":    config.SRIOVResource,
	}
}

// Cleanup dumps the journal and IRO logs on failure, then removes the
// namespace if this run created it. E2E_KEEP_CLUSTER_ON_FAILURE keeps the
// namespace on failure; E2E_KEEP_NAMESPACE always keeps it.
func (env *Env) Cleanup(ctx context.Context, tb TB) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if tb.Failed() {
		env.logFailure(ctx, tb)
		if env.Config.KeepOnFailure {
			tb.Logf("keeping namespace %s after failure", env.Config.Namespace)
			return
		}
	}
	if env.CreatedNamespace && env.Config.DeleteNS {
		if err := env.Kube.DeleteNamespace(ctx, env.Config.Namespace); err != nil {
			tb.Logf("delete namespace %s: %v", env.Config.Namespace, err)
		}
	}
}

func (env *Env) logFailure(ctx context.Context, tb TB) {
	tb.Helper()
	if journal, err := env.Kube.ReadJournal(ctx, env.Config.Namespace, env.Config.StateCM); err == nil {
		tb.Logf("journal at failure: phase=%s reason=%q members=%v", journal.Phase, journal.Reason, journal.Tally())
	} else {
		tb.Logf("journal at failure: %v", err)
	}
	if logs, err := env.Kube.Logs(ctx, env.Config.IRONamespace, env.Config.IRODeployment); err == nil {
		tb.Logf("IRO logs at failure:\n%s", logs)
	} else {
		tb.Logf("IRO logs at failure: %v", err)
	}
}

// Journal reads the current journal.
func (env *Env) Journal(tb TB) Journal {
	tb.Helper()
	journal, err := env.Kube.ReadJournal(context.Background(), env.Config.Namespace, env.Config.StateCM)
	if err != nil {
		tb.Fatalf("read journal: %v", err)
	}
	return journal
}

// WaitJournal polls the journal until predicate holds, or fails with the last
// phase, reason and member tally.
func (env *Env) WaitJournal(tb TB, timeout time.Duration, predicate func(Journal) bool) Journal {
	tb.Helper()
	var last Journal
	err := Eventually(context.Background(), timeout, 2*time.Second, func(ctx context.Context) error {
		journal, err := env.Kube.ReadJournal(ctx, env.Config.Namespace, env.Config.StateCM)
		if err != nil {
			return err
		}
		last = journal
		if predicate(journal) {
			return nil
		}
		return fmt.Errorf("phase=%s reason=%q members=%v", journal.Phase, journal.Reason, journal.Tally())
	})
	if err != nil {
		tb.Fatalf("wait journal: %v (last phase=%s reason=%q members=%v)", err, last.Phase, last.Reason, last.Tally())
	}
	return last
}

// WaitServing waits for the group to have the expected admitted members.
func (env *Env) WaitServing(tb TB, ranks int) Journal {
	tb.Helper()
	journal := env.WaitJournal(tb, env.Config.Startup, func(journal Journal) bool {
		return journal.Phase == "serving" && len(journal.Admitted()) == ranks
	})
	env.WaitActivePorts(context.Background(), tb, journal)
	return journal
}

// WaitActivePorts waits for IRO to write the admitted members' ports to the
// Pod annotation. A missing get or patch permission in IRO's Role shows up here
// instead of passing silently.
func (env *Env) WaitActivePorts(ctx context.Context, tb TB, journal Journal) {
	tb.Helper()
	ports := make([]int, 0, len(journal.Admitted()))
	for _, id := range journal.Admitted() {
		rank, ok := rankOf(id)
		if !ok {
			continue
		}
		ports = append(ports, env.Config.APIPort+rank)
	}
	sort.Ints(ports)
	expected := make([]string, 0, len(ports))
	for _, port := range ports {
		expected = append(expected, strconv.Itoa(port))
	}
	want := strings.Join(expected, ",")
	err := Eventually(ctx, 60*time.Second, 2*time.Second, func(ctx context.Context) error {
		pod, err := env.Kube.Pod(ctx, env.Config.Namespace, env.Config.Pod)
		if err != nil {
			return err
		}
		if got := pod.Annotations[activePortsAnnotation]; got != want {
			return fmt.Errorf("pod %s annotation %s=%q, want %q", env.Config.Pod, activePortsAnnotation, got, want)
		}
		return nil
	})
	if err != nil {
		tb.Fatalf("wait active ports: %v", err)
	}
}

func rankOf(memberID string) (int, bool) {
	if !strings.HasPrefix(memberID, "dp") {
		return 0, false
	}
	rest := strings.TrimPrefix(memberID, "dp")
	index := strings.Index(rest, "@")
	if index < 0 {
		return 0, false
	}
	rank, err := strconv.Atoi(rest[:index])
	if err != nil {
		return 0, false
	}
	return rank, true
}

// IROLogs returns the recent IRO Deployment log.
func (env *Env) IROLogs(tb TB) string {
	tb.Helper()
	logs, err := env.Kube.Logs(context.Background(), env.Config.IRONamespace, env.Config.IRODeployment)
	if err != nil {
		tb.Fatalf("read IRO logs: %v", err)
	}
	if strings.TrimSpace(logs) == "" {
		tb.Fatalf("IRO log %s/%s is empty", env.Config.IRONamespace, env.Config.IRODeployment)
	}
	return logs
}

// PodState reads the engine Pod state.
func (env *Env) PodState(tb TB) PodState {
	tb.Helper()
	state, err := env.Kube.PodState(context.Background(), env.Config.Namespace, env.Config.Pod, env.Config.Container)
	if err != nil {
		tb.Fatalf("read pod state: %v", err)
	}
	return state
}

// EnsureFull reports whether the group is serving with all ranks and the
// current Pod UID is the one the journal lists. Otherwise it recreates the Pod.
func (env *Env) EnsureFull(ctx context.Context, tb TB) error {
	tb.Helper()
	fresh, err := env.fullFresh(ctx)
	if err != nil {
		return err
	}
	if fresh {
		return nil
	}
	return env.Recreate(ctx, tb)
}

// Recreate deletes the engine Pod and waits for a new Pod UID to appear in both
// the cluster and the journal, with every rank admitted. Waiting for the UID
// avoids accepting the old journal, which can still say serving for a moment.
func (env *Env) Recreate(ctx context.Context, tb TB) error {
	tb.Helper()
	oldUID := ""
	if pod, err := env.Kube.Pod(ctx, env.Config.Namespace, env.Config.Pod); err == nil {
		oldUID = string(pod.UID)
	}
	tb.Logf("recreating group: deleting Pod %s (uid %s)", env.Config.Pod, oldUID)
	if err := env.Kube.DeletePod(ctx, env.Config.Namespace, env.Config.Pod); err != nil {
		return err
	}
	var newUID string
	err := Eventually(ctx, env.Config.Startup, 5*time.Second, func(ctx context.Context) error {
		pod, err := env.Kube.Pod(ctx, env.Config.Namespace, env.Config.Pod)
		if err != nil {
			return err
		}
		uid := string(pod.UID)
		if uid == oldUID {
			return fmt.Errorf("pod uid is still %s", uid)
		}
		journal, err := env.Kube.ReadJournal(ctx, env.Config.Namespace, env.Config.StateCM)
		if err != nil {
			return err
		}
		if !fullGroup(journal, env.Config.Ranks) {
			return fmt.Errorf("phase=%s admitted=%d excluded=%d", journal.Phase,
				len(journal.Admitted()), len(journal.Excluded()))
		}
		if !journal.PodListed(uid) {
			return fmt.Errorf("journal does not list pod uid %s", uid)
		}
		if oldUID != "" && journal.PodListed(oldUID) {
			return fmt.Errorf("journal still lists old pod uid %s", oldUID)
		}
		if !journal.MembersMatchPods() {
			return fmt.Errorf("admitted members do not match the journal's pods")
		}
		newUID = uid
		return nil
	})
	if err != nil {
		return err
	}
	tb.Logf("fresh group serving with Pod uid %s", newUID)
	return nil
}

func (env *Env) fullFresh(ctx context.Context) (bool, error) {
	journal, err := env.Kube.ReadJournal(ctx, env.Config.Namespace, env.Config.StateCM)
	if err != nil {
		return false, err
	}
	if !fullGroup(journal, env.Config.Ranks) || !journal.MembersMatchPods() {
		return false, nil
	}
	pod, err := env.Kube.Pod(ctx, env.Config.Namespace, env.Config.Pod)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return journal.PodListed(string(pod.UID)), nil
}

func fullGroup(journal Journal, ranks int) bool {
	return journal.Phase == "serving" && len(journal.Admitted()) == ranks && len(journal.Excluded()) == 0
}

// Render replaces only allowlisted ${NAME} placeholders. Variables the engine
// command owns, such as ${LWS_LEADER_ADDRESS}, stay for the container shell.
func Render(template string, values map[string]string, allowed []string) string {
	allow := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		allow[name] = struct{}{}
	}
	return placeholder.ReplaceAllStringFunc(template, func(match string) string {
		name := match[2 : len(match)-1]
		if _, ok := allow[name]; !ok {
			return match
		}
		return values[name]
	})
}

func readArtifact(name string) (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("locate harness source")
	}
	path := filepath.Join(filepath.Dir(file), "..", "artifacts", "base", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read fixture %s: %w", name, err)
	}
	return string(raw), nil
}

// CountMarker counts occurrences of a log marker.
func CountMarker(logs, marker string) int {
	return strings.Count(logs, marker)
}

// FirstLineContaining returns the first log line with the marker, or an empty string.
func FirstLineContaining(logs, marker string) string {
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, marker) {
			return line
		}
	}
	return ""
}

// LastLineContaining returns the last log line with the marker, or an empty string.
func LastLineContaining(logs, marker string) string {
	lines := strings.Split(logs, "\n")
	for index := len(lines) - 1; index >= 0; index-- {
		if strings.Contains(lines[index], marker) {
			return lines[index]
		}
	}
	return ""
}
