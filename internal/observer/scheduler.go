// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package observer samples engine state only on the elected manager.
package observer

import (
	"context"
	"slices"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

type entry struct {
	target   *r.Target
	uid      types.UID
	sample   *r.Snapshot
	at       time.Time
	since    time.Time
	expires  time.Time
	interval time.Duration
}

type Scheduler struct {
	driver  r.Sampler
	timeout time.Duration
	queue   workqueue.TypedDelayingInterface[types.NamespacedName]
	Events  chan event.GenericEvent
	mu      sync.Mutex
	entries map[types.NamespacedName]*entry
}

func New(driver r.Sampler, timeout time.Duration) *Scheduler {
	return &Scheduler{
		driver: driver, timeout: timeout,
		queue:  workqueue.NewTypedDelayingQueue[types.NamespacedName](),
		Events: make(chan event.GenericEvent, 128), entries: map[types.NamespacedName]*entry{},
	}
}

func (*Scheduler) NeedLeaderElection() bool { return true }

func (s *Scheduler) Start(ctx context.Context) error {
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for {
				key, stop := s.queue.Get()
				if stop {
					return
				}
				s.poll(ctx, key)
				s.queue.Done(key)
			}
		})
	}
	<-ctx.Done()
	s.queue.ShutDown()
	workers.Wait()
	return nil
}

func (s *Scheduler) Forget(key types.NamespacedName) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, key)
}

func (s *Scheduler) Watch(key types.NamespacedName, uid types.UID, target *r.Target, interval time.Duration) r.Observation {
	s.mu.Lock()
	defer s.mu.Unlock()
	item := s.entries[key]
	if item == nil || item.uid != uid || !item.target.Same(target) {
		s.entries[key] = &entry{target: target, uid: uid, interval: interval}
		s.queue.Add(key)
		return r.Observation{}
	}
	if interval < item.interval {
		s.queue.Add(key)
	}
	item.interval = interval
	if !item.expires.IsZero() && time.Now().After(item.expires) {
		s.queue.Add(key)
		return r.Observation{}
	}
	return r.Observation{Snapshot: item.sample, Started: item.at, Since: item.since}
}

func (s *Scheduler) poll(ctx context.Context, key types.NamespacedName) {
	s.mu.Lock()
	item := s.entries[key]
	s.mu.Unlock()
	if item == nil || ctx.Err() != nil {
		return
	}
	start := time.Now()
	bounded, cancel := context.WithTimeout(ctx, s.timeout)
	sample := s.driver.Observe(bounded, item.target)
	cancel()
	s.mu.Lock()
	if s.entries[key] != item {
		s.mu.Unlock()
		return
	}
	delay := item.interval
	gap := item.sample == nil || sample == nil || start.After(item.expires)
	changed := gap || !slices.Equal(item.sample.Samples, sample.Samples)
	if gap || changed && !sameLosses(item.sample.Samples, sample.Samples) {
		item.since = start
	}
	item.sample, item.at = sample, start
	item.expires = start.Add(s.timeout + 2*delay)
	s.mu.Unlock()
	if changed {
		group := &api.EngineGroup{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, UID: item.uid}}
		select {
		case s.Events <- event.GenericEvent{Object: group}:
		case <-ctx.Done():
			return
		}
	}
	s.queue.AddAfter(key, wait.Jitter(delay, 0.1))
}

// A peer can move from diagnosis to waiting while the same worker is gone.
// Its transition wakes the controller without restarting fault confirmation.
func sameLosses(before, after []r.Sample) bool {
	if len(before) != len(after) {
		return false
	}
	for i := range before {
		a, b := &before[i], &after[i]
		if a.State != r.Terminal && b.State != r.Terminal {
			continue
		}
		if a.State != b.State || a.Member != b.Member || a.LayoutVerified != b.LayoutVerified {
			return false
		}
	}
	return true
}
