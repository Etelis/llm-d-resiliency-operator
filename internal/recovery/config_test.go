// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package recovery_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

func TestNamespaceSettings(t *testing.T) {
	t.Parallel()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "iro-config", UID: "cfg", ResourceVersion: "41"},
		Data:       map[string]string{"confirmWindow": "2s", "maxConcurrentGrowthPerSet": "1"},
	}
	cfg, err := recovery.Parse(cm)
	if err != nil || cfg.DiagnosisTimeout != 75*time.Second || cfg.ConfirmWindow != 2*time.Second ||
		cfg.MaxConcurrentGrowthPerSet != 1 {
		t.Fatalf("namespace settings: %+v %v", cfg, err)
	}
	for key, value := range map[string]string{
		"confirmWindow": "-1s", "maxConcurrentGrowthPerSet": "0", "actionTimeout": "broken", "growthTimeout": "1ms",
		"diagnosisTimeout": "0s", "unknownKey": "true", "observationInterval": "10ms", "progressInterval": "3h",
	} {
		invalid := cm.DeepCopy()
		invalid.Data[key] = value
		if _, err := recovery.Parse(invalid); err == nil {
			t.Errorf("accepted %s=%s", key, value)
		}
	}
	if _, err := recovery.Parse(nil); err == nil {
		t.Error("empty policy authorized")
	}
}
