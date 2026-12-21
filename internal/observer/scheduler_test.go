// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package observer_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/llm-d/llm-d-resiliency-operator/internal/observer"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type delayed struct {
	entered chan struct{}
	resume  chan struct{}
}

func (d *delayed) Observe(ctx context.Context, target *r.Target) *r.Snapshot {
	if target.Endpoints[0].IP == "192.0.2.1" {
		close(d.entered)
		select {
		case <-ctx.Done():
			return nil
		case <-d.resume:
		}
	}
	return &r.Snapshot{Samples: []r.Sample{{State: target.Endpoints[0].IP}}}
}

type runnable interface {
	NeedLeaderElection() bool
	Start(context.Context) error
}

func start(t *testing.T, worker runnable) {
	t.Helper()
	if !worker.NeedLeaderElection() {
		t.Fatal("observer escaped leader election")
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- worker.Start(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("observer did not stop")
		}
	})
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case x := <-ch:
		return x
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not make progress")
	}
	var zero T
	return zero
}

func TestDiscardDelayedSamples(t *testing.T) {
	t.Parallel()
	key := types.NamespacedName{Namespace: "serving", Name: "group"}
	old := &r.Target{Endpoints: []r.Endpoint{{IP: "192.0.2.1"}}}
	current := &r.Target{Endpoints: []r.Endpoint{{IP: "192.0.2.2"}}}
	backend := &delayed{entered: make(chan struct{}), resume: make(chan struct{})}
	scheduler := observer.New(backend, time.Second)
	start(t, scheduler)
	const interval = 10 * time.Millisecond
	if scheduler.Watch(key, "old", old, interval).Snapshot != nil {
		t.Fatal("cached first sample")
	}
	receive(t, backend.entered)
	scheduler.Forget(key)
	if scheduler.Watch(key, "new", current, interval).Snapshot != nil {
		t.Fatal("leaked stale result")
	}
	close(backend.resume)
	if got := receive(t, scheduler.Events).Object.GetUID(); got != "new" {
		t.Fatal(got)
	}
	before := scheduler.Watch(key, "new", current, interval)
	if before.Snapshot == nil || before.Snapshot.Samples[0].State != "192.0.2.2" {
		t.Fatal("wrong observation")
	}
	select {
	case <-scheduler.Events:
		t.Fatal("unchanged state caused an event")
	case <-time.After(100 * time.Millisecond):
	}
	after := scheduler.Watch(key, "new", current, interval)
	if !after.Started.After(before.Started) || after.Since != before.Since {
		t.Fatal("lost continuous confirmation window")
	}
}

type samples chan *r.Snapshot

func (seq samples) Observe(ctx context.Context, _ *r.Target) *r.Snapshot {
	select {
	case next := <-seq:
		return next
	case <-ctx.Done():
		return nil
	}
}

func TestConfirmTerminalIdentityIndependently(t *testing.T) {
	t.Parallel()
	seq := make(samples, 4)
	key := types.NamespacedName{Name: "group", Namespace: "serving"}
	target := &r.Target{Endpoints: make([]r.Endpoint, 2)}
	scheduler := observer.New(seq, time.Second)
	start(t, scheduler)
	const interval = 10 * time.Millisecond
	scheduler.Watch(key, "group-id", target, interval)
	observe := func(peer, id string) r.Observation {
		t.Helper()
		lost := r.Sample{State: r.Terminal, LayoutVerified: true}
		lost.Member.Slot = 1
		lost.Member.Instance = id
		seq <- &r.Snapshot{Expected: 2, Samples: []r.Sample{{State: peer}, lost}}
		receive(t, scheduler.Events)
		return scheduler.Watch(key, "group-id", target, interval)
	}
	first := observe(r.Diagnosing, "one")
	next := observe(r.Waiting, "one")
	if first.Since.IsZero() || next.Since != first.Since || !next.Started.After(first.Started) {
		t.Fatal("unrelated survivor transition reset the terminal evidence")
	}
	replaced := observe(r.Waiting, "two")
	if replaced.Since != replaced.Started || !replaced.Since.After(first.Since) {
		t.Fatal("a replacement inherited terminal evidence")
	}
}

func TestFasterPollingKeepsPriorObservation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		seq := make(samples, 2)
		key := types.NamespacedName{Name: "group", Namespace: "serving"}
		target := &r.Target{Endpoints: make([]r.Endpoint, 2)}
		scheduler := observer.New(seq, time.Second)
		start(t, scheduler)
		scheduler.Watch(key, "group-id", target, 20*time.Second)
		seq <- &r.Snapshot{Expected: 2, Samples: []r.Sample{{State: r.Diagnosing}, {State: r.Terminal}}}
		receive(t, scheduler.Events)
		time.Sleep(4 * time.Second)
		before := scheduler.Watch(key, "group-id", target, 100*time.Millisecond)
		if before.Snapshot == nil {
			t.Fatal("shorter interval discarded a valid observation")
		}
		seq <- &r.Snapshot{Expected: 2, Samples: []r.Sample{{State: r.Waiting}, {State: r.Terminal}}}
		receive(t, scheduler.Events)
		after := scheduler.Watch(key, "group-id", target, 100*time.Millisecond)
		if after.Since != before.Since || !after.Started.After(before.Started) {
			t.Fatal("faster polling reset confirmation")
		}
	})
}
