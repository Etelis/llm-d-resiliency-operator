// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// Kube is the cluster access used by the harness. Typed client calls read and
// create objects; kubectl carries exec, logs and apply so the same code works
// against a context, a direct server URL and a Kind cluster.
type Kube struct {
	config *Config
	client kubernetes.Interface
}

// NewKube builds a client for the configured context. A direct E2E_SERVER
// overrides the context's host and TLS name, matching the scripts' KUBE_SERVER.
func NewKube(config *Config) (*Kube, error) {
	if config.Context == "" {
		return nil, errNoContext
	}
	if config.Server != "" && config.TLSServerName == "" {
		return nil, errNoTLSServerName
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if config.Kubeconfig != "" {
		loadingRules.ExplicitPath = config.Kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{CurrentContext: config.Context}
	if config.Server != "" {
		overrides.ClusterInfo.Server = config.Server
		overrides.ClusterInfo.TLSServerName = config.TLSServerName
	}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig for %q: %w", config.Context, err)
	}
	restConfig.Timeout = 30 * time.Second
	client, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build clientset: %w", err)
	}
	return &Kube{config: config, client: client}, nil
}

// EnsureNamespace creates the namespace and reports whether it created it.
func (kube *Kube) EnsureNamespace(ctx context.Context, namespace string) (bool, error) {
	_, err := kube.client.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
	if err == nil {
		return false, nil
	}
	if !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("read namespace %s: %w", namespace, err)
	}
	_, err = kube.client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	}, metav1.CreateOptions{})
	if err != nil {
		return false, fmt.Errorf("create namespace %s: %w", namespace, err)
	}
	return true, nil
}

// DeleteNamespace removes the namespace and waits for it to disappear.
func (kube *Kube) DeleteNamespace(ctx context.Context, namespace string) error {
	err := kube.client.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete namespace %s: %w", namespace, err)
	}
	return Eventually(ctx, 2*time.Minute, 2*time.Second, func(ctx context.Context) error {
		_, err := kube.client.CoreV1().Namespaces().Get(ctx, namespace, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("namespace %s still present", namespace)
	})
}

// Pod returns the named Pod.
func (kube *Kube) Pod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	pod, err := kube.client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read pod %s/%s: %w", namespace, name, err)
	}
	return pod, nil
}

// DeletePod removes the named Pod. The workload controller recreates it.
func (kube *Kube) DeletePod(ctx context.Context, namespace, name string) error {
	err := kube.client.CoreV1().Pods(namespace).Delete(ctx, name, metav1.DeleteOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("delete pod %s/%s: %w", namespace, name, err)
	}
	return nil
}

// CheckSecret verifies the named Secret exists in the namespace.
func (kube *Kube) CheckSecret(ctx context.Context, namespace, name string) error {
	_, err := kube.client.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("secret %s/%s not found", namespace, name)
	}
	if err != nil {
		return fmt.Errorf("read secret %s/%s: %w", namespace, name, err)
	}
	return nil
}

// CheckPVC verifies the named PersistentVolumeClaim exists and is Bound.
func (kube *Kube) CheckPVC(ctx context.Context, namespace, name string) error {
	claim, err := kube.client.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("persistentvolumeclaim %s/%s not found", namespace, name)
	}
	if err != nil {
		return fmt.Errorf("read persistentvolumeclaim %s/%s: %w", namespace, name, err)
	}
	if claim.Status.Phase != corev1.ClaimBound {
		return fmt.Errorf("persistentvolumeclaim %s/%s is %s, want Bound", namespace, name, claim.Status.Phase)
	}
	return nil
}

// ConfigMap returns the named ConfigMap.
func (kube *Kube) ConfigMap(ctx context.Context, namespace, name string) (*corev1.ConfigMap, error) {
	configMap, err := kube.client.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read configmap %s/%s: %w", namespace, name, err)
	}
	return configMap, nil
}

// PodState is the part of a Pod the scenarios compare before and after a fault.
type PodState struct {
	Phase    string
	Ready    bool
	UID      string
	Restarts int32
}

// PodState reads the phase, readiness, UID and restart count of the engine container.
func (kube *Kube) PodState(ctx context.Context, namespace, name, container string) (PodState, error) {
	pod, err := kube.Pod(ctx, namespace, name)
	if err != nil {
		return PodState{}, err
	}
	state := PodState{Phase: string(pod.Status.Phase), UID: string(pod.UID)}
	for index := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[index]
		if status.Name == container {
			state.Ready = status.Ready
			state.Restarts = status.RestartCount
		}
	}
	return state, nil
}

// Apply applies YAML with kubectl so the harness does not depend on the LWS
// type being linked into the test binary.
func (kube *Kube) Apply(ctx context.Context, manifest []byte) (string, error) {
	return kube.runKubectl(ctx, bytes.NewReader(manifest), "apply", "-f", "-")
}

// RolloutStatus waits for a Deployment to become available.
func (kube *Kube) RolloutStatus(ctx context.Context, namespace, deployment string, timeout time.Duration) error {
	_, err := kube.runKubectl(ctx, nil, "-n", namespace, "rollout", "status",
		"deployment/"+deployment, "--timeout="+timeout.String())
	return err
}

// Logs returns the recent log of a Deployment.
func (kube *Kube) Logs(ctx context.Context, namespace, deployment string) (string, error) {
	return kube.runKubectl(ctx, nil, "-n", namespace, "logs", "deployment/"+deployment, "--tail=4000")
}

// Exec runs a shell script inside a container and returns its stdout.
func (kube *Kube) Exec(ctx context.Context, namespace, pod, container, script string, args ...string) (string, error) {
	command := make([]string, 0, 11+len(args))
	command = append(command, "-n", namespace, "exec", "-i", pod, "-c", container, "--", "/bin/sh", "-s", "--")
	command = append(command, args...)
	return kube.runKubectl(ctx, strings.NewReader(script), command...)
}

func (kube *Kube) runKubectl(ctx context.Context, stdin io.Reader, args ...string) (string, error) {
	base := make([]string, 0, 8)
	if kube.config.Context != "" {
		base = append(base, "--context", kube.config.Context)
	}
	if kube.config.Server != "" {
		base = append(base, "--server", kube.config.Server, "--tls-server-name", kube.config.TLSServerName)
	}
	command := exec.CommandContext(ctx, "kubectl", append(base, args...)...) //nolint:gosec // kubectl is the harness transport.
	if stdin != nil {
		command.Stdin = stdin
	}
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	if err := command.Run(); err != nil {
		return stdout.String(), fmt.Errorf("kubectl %s: %w: %s", strings.Join(args, " "), err,
			strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}
