// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package recovery evaluates one engine group using observations and its persisted checkpoint.
package recovery

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const ConfigName = "iro-config"

type Config struct {
	DiagnosisTimeout          time.Duration
	ConfirmWindow             time.Duration
	HealthTTL                 time.Duration
	ObservationInterval       time.Duration
	ProgressInterval          time.Duration
	ActionTimeout             time.Duration
	GrowthTimeout             time.Duration
	MaxConcurrentGrowthPerSet int
}

func Parse(cm *corev1.ConfigMap) (Config, error) {
	if cm == nil || cm.Name != ConfigName || cm.UID == "" || cm.ResourceVersion == "" ||
		cm.DeletionTimestamp != nil || len(cm.BinaryData) > 0 {
		return Config{}, errors.New("missing or invalid iro-config")
	}
	cfg := Config{
		DiagnosisTimeout: 75 * time.Second,
		HealthTTL:        time.Minute,
		ConfirmWindow:    2 * time.Second, ObservationInterval: 3 * time.Second, ProgressInterval: 500 * time.Millisecond,
		ActionTimeout: 3 * time.Minute, GrowthTimeout: 6 * time.Minute, MaxConcurrentGrowthPerSet: 1,
	}
	values := map[string]*time.Duration{
		"diagnosisTimeout": &cfg.DiagnosisTimeout,
		"healthTTL":        &cfg.HealthTTL, "confirmWindow": &cfg.ConfirmWindow, "observationInterval": &cfg.ObservationInterval,
		"progressInterval": &cfg.ProgressInterval, "actionTimeout": &cfg.ActionTimeout, "growthTimeout": &cfg.GrowthTimeout,
	}
	for name, raw := range cm.Data {
		if name == "maxConcurrentGrowthPerSet" {
			count, err := strconv.Atoi(raw)
			if err != nil || count < 1 || count > 32 {
				return Config{}, errors.New("maxConcurrentGrowthPerSet must be between 1 and 32")
			}
			cfg.MaxConcurrentGrowthPerSet = count
			continue
		}
		dest, ok := values[name]
		if !ok {
			return Config{}, fmt.Errorf("unknown iro-config key %q", name)
		}
		duration, err := time.ParseDuration(raw)
		if err != nil || duration < 100*time.Millisecond || duration > time.Hour {
			return Config{}, fmt.Errorf("invalid duration for %q", name)
		}
		*dest = duration
	}
	if cfg.ProgressInterval > cfg.ObservationInterval || cfg.ObservationInterval > time.Minute ||
		cfg.ActionTimeout < 3*time.Second || cfg.GrowthTimeout < cfg.ActionTimeout || cfg.ActionTimeout <= cfg.ProgressInterval {
		return Config{}, errors.New("inconsistent observation intervals or action timeouts")
	}
	return cfg, nil
}
