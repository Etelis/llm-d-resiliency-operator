// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginefault_test

import (
	"errors"
	"flag"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginefault"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine"
	"github.com/llm-d/llm-d-resiliency-operator/internal/journal"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload"
)

type timeoutFactory struct {
	pause      time.Duration
	validation error
	built      error
}

func (*timeoutFactory) BindFlags(*flag.FlagSet) {}

func (factory *timeoutFactory) New() (engine.Engine, error) { return nil, factory.built }

func (factory *timeoutFactory) ValidateApplyTimeout(applyTimeout time.Duration) error {
	if factory.pause >= applyTimeout {
		return factory.validation
	}
	return nil
}

type stubWorkloadFactory struct{}

func (*stubWorkloadFactory) BindFlags(*flag.FlagSet) {}

func (*stubWorkloadFactory) New(client.Reader, client.Client) (workload.Workload, journal.Journal, error) {
	return nil, nil, errors.New("unused")
}

func TestSetupRejectsPauseTimeoutNotShorterThanApplyTimeout(t *testing.T) {
	t.Parallel()
	validationErr := errors.New("pause timeout must be shorter than apply timeout")
	builtErr := errors.New("engine built")
	for _, test := range []struct {
		name  string
		pause time.Duration
		want  error
	}{
		{"shorter", 4 * time.Second, builtErr},
		{"equal", 5 * time.Second, validationErr},
		{"longer", 6 * time.Second, validationErr},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			options := enginefault.Options{
				Enabled: true, Engine: "fake", Workload: "fake", Config: enginefault.Defaults(),
				Engines: map[string]enginefault.EngineFactory{
					"fake": &timeoutFactory{pause: test.pause, validation: validationErr, built: builtErr},
				},
				Workloads: map[string]enginefault.WorkloadFactory{"fake": &stubWorkloadFactory{}},
			}
			options.Config.ApplyTimeout = 5 * time.Second
			if err := options.Setup(nil, nil); !errors.Is(err, test.want) {
				t.Fatalf("err %v, want %v", err, test.want)
			}
		})
	}
}
