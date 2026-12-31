// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

const batchSize = 8

type check struct {
	due      time.Time
	active   bool
	growth   bool
	sample   observation
	verified time.Time
}

type schedule struct {
	uid       types.UID
	version   string
	cfg       r.Config
	enabled   bool
	mode      string
	desired   int64
	unsettled bool
	wakeup    time.Time
	urgent    bool
	checks    map[types.UID]*check
}

// A watch and a timer enqueue the same key. Wake early for a watch and
// invalidate every timer and proof on a changed owner, checkpoint or policy.
func (q *schedule) selectJobs(group *api.LWSRecovery, inv *r.Inventory, jobs []work,
	cfg r.Config, enabled bool, start time.Time,
) []*work {
	mode, desired := "", int64(0)
	if inv != nil {
		mode, desired = inv.Mode, inv.Desired
	}
	unsettled := inv != nil && inv.Policy.Unsettled
	if q.unsettled != unsettled || q.uid != group.UID || q.version != group.ResourceVersion || q.cfg != cfg ||
		q.enabled != enabled || q.mode != mode || q.desired != desired {
		*q = schedule{uid: group.UID, cfg: cfg, enabled: enabled, mode: mode, desired: desired, unsettled: unsettled}
	}
	now := time.Now()
	wake := start.Before(q.wakeup)
	checks := make(map[types.UID]*check, len(jobs))
	due := make([]*work, 0, len(jobs))
	for i := range jobs {
		job := &jobs[i]
		uid := job.State.LeaderPodUID
		next, ok := q.checks[uid]
		if !ok || next.active != job.active {
			next = &check{due: now, active: job.active}
		}
		if wake && next.due.After(now) {
			next.due = now
		}
		job.verified, job.ttl = next.verified, cfg.HealthTTL
		checks[uid] = next
		if !next.due.After(now) {
			due = append(due, job)
		}
	}
	q.checks = checks
	slices.SortStableFunc(due, func(a, b *work) int {
		return checks[a.State.LeaderPodUID].due.Compare(checks[b.State.LeaderPodUID].due)
	})
	batch := q.reserve(due, now)
	if desired > 1 && len(batch) < batchSize {
		batch = q.withPeer(batch, jobs)
	}
	for _, job := range batch {
		job.sample = checks[job.State.LeaderPodUID].sample
	}
	return batch
}

// A reservation and a planned action each need a peer observed in this
// turn. Pull one check forward without accelerating the whole group.
func (q *schedule) withPeer(batch []*work, jobs []work) []*work {
	var growing *work
	for _, job := range batch {
		if job.active && len(job.State.Admitted) > 0 &&
			(job.State.GrowthClaim != "" || q.checks[job.State.LeaderPodUID].growth) {
			growing = job
			break
		}
	}
	if growing == nil {
		return batch
	}
	var peer *work
	for i := range jobs {
		job := &jobs[i]
		if !job.active || job == growing || job.State.GrowthClaim != "" || job.State.Pending != nil || len(job.State.Admitted) == 0 {
			continue
		}
		if slices.Contains(batch, job) {
			return batch
		}
		if peer == nil || q.checks[job.State.LeaderPodUID].due.Before(q.checks[peer.State.LeaderPodUID].due) {
			peer = job
		}
	}
	if peer != nil {
		batch = append(batch, peer)
	}
	return batch
}

// Give late confirmations and retirements a turn without slow siblings.
// Alternate with a shared batch so a backlog cannot starve ordinary checks.
func (q *schedule) reserve(due []*work, now time.Time) []*work {
	withdraw := func(job *work) bool { return job.State.Retirement != nil }
	confirm := func(job *work) bool {
		sample := &q.checks[job.State.LeaderPodUID].sample
		return sample.Snapshot != nil && sample.Started.Before(sample.first.Add(q.cfg.ConfirmWindow))
	}
	if !q.urgent && len(due) > 1 {
		var urgent []*work
		for _, job := range due {
			next := q.checks[job.State.LeaderPodUID]
			if (withdraw(job) || confirm(job)) && now.Sub(next.due) >= q.cfg.ProgressInterval {
				urgent = append(urgent, job)
			}
		}
		if len(urgent) > 0 {
			due = urgent
			q.urgent = true
			return due[:min(len(due), batchSize)]
		}
	}
	q.urgent = false
	if len(due) <= batchSize {
		return due
	}
	reserved := 0
	for _, urgent := range []func(*work) bool{
		withdraw,
		confirm,
		func(job *work) bool { return job.State.Pending != nil || !job.active },
	} {
		if i := slices.IndexFunc(due[reserved:], urgent); i >= 0 {
			job := due[reserved+i]
			copy(due[reserved+1:], due[reserved:reserved+i])
			due[reserved] = job
			reserved++
		}
	}
	return due[:batchSize]
}

func (q *schedule) update(ctx context.Context, group *api.LWSRecovery, jobs []work) time.Duration {
	q.version = group.ResourceVersion
	now := time.Now()
	q.wakeup = now.Add(backstop)
	var backlog int
	for i := range jobs {
		job := &jobs[i]
		uid := job.State.LeaderPodUID
		if job.remove {
			delete(q.checks, uid)
			q.wakeBy(now.Add(time.Second))
			continue
		}
		next := q.checks[uid]
		if !job.finished.IsZero() {
			next.due = job.finished.Add(job.delay)
			next.growth = job.request
			next.verified = time.Time{}
			if job.serving {
				next.verified = job.verified
			}
			next.sample = observation{}
			if job.active && job.confirming() {
				next.sample = job.sample
			}
		}
		q.wakeBy(next.due)
		if !next.due.After(now) {
			backlog++
		}
	}
	if backlog > 0 {
		ctrl.LoggerFrom(ctx).V(1).Info("Replica observations due", "count", backlog, "oldestDelay", now.Sub(q.wakeup))
	}
	return max(time.Millisecond, time.Until(q.wakeup))
}

func (q *schedule) wakeBy(due time.Time) {
	if due.Before(q.wakeup) {
		q.wakeup = due
	}
}
