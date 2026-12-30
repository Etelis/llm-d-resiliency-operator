// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery_test

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestTerminalNeedsExactContainerExit(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		change   func(*corev1.Pod)
		terminal bool
		serving  bool
	}{
		"running": {func(*corev1.Pod) {}, false, true},
		"exited": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: exit(string(pod.UID), "Error")}
		}, true, false},
		"restarted in place": {func(pod *corev1.Pod) {
			status := &pod.Status.ContainerStatuses[0]
			status.LastTerminationState.Terminated = exit(status.ContainerID, "OOMKilled")
			status.ContainerID, status.RestartCount = "next", 1
		}, false, true},
		"restarted twice": {func(pod *corev1.Pod) {
			status := &pod.Status.ContainerStatuses[0]
			status.LastTerminationState.Terminated = exit("second", "Error")
			status.ContainerID, status.RestartCount = "third", 2
		}, false, true},
		"status lost": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: exit(string(pod.UID), "ContainerStatusUnknown")}
		}, false, false},
		"no finish time": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ContainerID: string(pod.UID),
			}}
		}, false, false},
		"phase only": {func(pod *corev1.Pod) {
			pod.Status.Phase, pod.Status.ContainerStatuses = corev1.PodFailed, nil
		}, false, false},
		"not ready": {func(pod *corev1.Pod) {
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		}, false, true},
		"back off": {func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
		}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPool(t)
			p.admit(-1)
			p.edit(3, test.change)
			ep := p.inspect().Target.Endpoints[3]
			if ep.Terminal != test.terminal || (ep.IP != "") != test.serving || ep.Absent {
				t.Fatalf("%+v", ep)
			}
			old := p.group.State.Admitted[3]
			old.Port = 0
			if test.terminal && ep.Member != old {
				t.Fatal("terminal evidence lost the admitted identity")
			}
		})
	}
}

func exit(id, reason string) *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{ContainerID: id, Reason: reason, FinishedAt: metav1.Now()}
}

func TestExcludedSuccessorIsVisible(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	p.admit(3)
	lost := *p.group.State.Excluded
	lost.Port = 0
	p.edit(3, func(pod *corev1.Pod) {
		status := &pod.Status.ContainerStatuses[0]
		status.LastTerminationState.Terminated = exit(status.ContainerID, "Error")
		status.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}
	})
	if ep := p.inspect().Target.Endpoints[3]; !ep.Terminal || ep.Member != lost {
		t.Fatalf("%+v", ep)
	}
	p.edit(3, func(pod *corev1.Pod) {
		status := &pod.Status.ContainerStatuses[0]
		status.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
		status.ContainerID, status.RestartCount = "next", 1
	})
	if ep := p.inspect().Target.Endpoints[3]; ep.Terminal || ep.IP == "" || ep.Member.ContainerID != "next" ||
		ep.Member.RestartCount != 1 {
		t.Fatalf("%+v", ep)
	}
}

func TestDisappearanceIsNotTerminal(t *testing.T) {
	t.Parallel()
	p := newPool(t)
	p.admit(-1)
	must(t, p.src.Client.Delete(t.Context(), p.pod(3)))
	if ep := p.inspect().Target.Endpoints[3]; !ep.Absent || ep.Terminal || ep.IP != "" || ep.Member.Slot != 3 ||
		ep.Member.Pod.UID != "" {
		t.Fatalf("%+v", ep)
	}
	must(t, p.src.Client.Create(t.Context(), follower(3, "-next")))
	if ep := p.inspect().Target.Endpoints[3]; ep.Absent || ep.Terminal || ep.Member.Pod.UID != "deepseek-decode-0-3-next" {
		t.Fatalf("%+v", ep)
	}
}

func TestRecoveryNeedsExplicitPorts(t *testing.T) {
	t.Parallel()
	template := []string{"spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "annotations"}
	for name, change := range map[string]func(*pool){
		"":                func(*pool) {},
		"absent on Pod":   func(p *pool) { p.edit(1, func(pod *corev1.Pod) { delete(pod.Annotations, d.Ports) }) },
		"open on Pod":     func(p *pool) { p.edit(1, func(pod *corev1.Pod) { pod.Annotations[d.Ports] = "8000" }) },
		"absent template": func(p *pool) { unstructured.RemoveNestedField(p.set.Object, template...) },
		"open template": func(p *pool) {
			must(p.t, unstructured.SetNestedStringMap(p.set.Object, map[string]string{d.Ports: "8000"}, template...))
		},
		"open leader template": func(p *pool) {
			must(p.t, unstructured.SetNestedStringMap(p.set.Object, map[string]string{d.Ports: "8000"},
				"spec", "leaderWorkerTemplate", "leaderTemplate", "metadata", "annotations"))
		},
		"group restart": func(p *pool) {
			must(p.t, unstructured.SetNestedField(p.set.Object, "RecreateGroupOnPodRestart",
				"spec", "leaderWorkerTemplate", "restartPolicy"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPool(t)
			change(p)
			p.set.SetAnnotations(map[string]string{r.EngineAnnotation: "sglang"})
			must(t, p.src.Client.Update(t.Context(), p.set))
			target := p.inspect().Target
			if target.Recover != (name == "") || target.Engine != "sglang" {
				t.Fatalf("%+v", target)
			}
		})
	}
}
