// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	rl "k8s.io/client-go/tools/leaderelection/resourcelock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/leaderelection"
)

const renewDeadline = 10 * time.Second

var errLeaseExpired = errors.New("recovery lease has no current renewal")

// A resumed process can run controllers before the elector detects a lost Lease.
// Only acknowledged renewals authorize new writes, including each engine POST.
type recoveryLease struct {
	rl.Interface
	stop    chan struct{}
	mu      sync.Mutex
	until   time.Time
	revoked bool
}

func (opts *recoveryOptions) manager(config *rest.Config, options *ctrl.Options) (ctrl.Manager, error) {
	if opts.namespace == "" {
		return ctrl.NewManager(config, *options)
	}

	// Keep election independent of the guarded client. Both use the same
	// controller-runtime lock and election identity.
	lease := &recoveryLease{stop: make(chan struct{})}
	deadline := renewDeadline
	options.RenewDeadline = &deadline
	options.LeaderElectionReleaseOnCancel = false
	options.LeaderElectionResourceLockInterface = lease
	guarded := rest.CopyConfig(config)
	guarded.Wrap(lease.wrap)
	mgr, err := ctrl.NewManager(guarded, *options)
	if err != nil {
		return nil, err
	}

	// The manager supplies the event recorder. The elector starts in Start.
	lease.Interface, err = leaderelection.NewResourceLock(rest.CopyConfig(config), mgr, leaderelection.Options{
		LeaderElection: true, LeaderElectionID: options.LeaderElectionID,
		LeaderElectionNamespace: opts.namespace, RenewDeadline: deadline,
	})
	if err != nil {
		return nil, err
	}
	if err := mgr.Add(lease); err != nil {
		return nil, err
	}
	opts.lease = lease
	return mgr, nil
}

func (l *recoveryLease) Get(ctx context.Context) (*rl.LeaderElectionRecord, []byte, error) {
	record, raw, err := l.Interface.Get(ctx)
	if apierrors.IsNotFound(err) || (err == nil && record.HolderIdentity != l.Identity()) {
		l.mu.Lock()
		if !l.until.IsZero() {
			l.revoke()
		}
		l.mu.Unlock()
	}
	return record, raw, err
}

//nolint:gocritic // The resource lock interface takes the record by value.
func (l *recoveryLease) Create(ctx context.Context, record rl.LeaderElectionRecord) error {
	return l.renew(ctx, &record, l.Interface.Create)
}

//nolint:gocritic // The resource lock interface takes the record by value.
func (l *recoveryLease) Update(ctx context.Context, record rl.LeaderElectionRecord) error {
	return l.renew(ctx, &record, l.Interface.Update)
}

func (l *recoveryLease) Start(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-l.stop:
		return errLeaseExpired
	}
}

// Check elapsed and wall time. The monotonic clock may stop during host sleep.
func inWindow(now, until time.Time) bool {
	return now.Before(until) && now.Round(0).Before(until.Round(0))
}

func (l *recoveryLease) revoke() {
	if !l.revoked {
		l.revoked = true
		close(l.stop)
	}
}

// All calls hold mu. An expired manager cannot revive its old controllers.
func (l *recoveryLease) expired(now time.Time) bool {
	if !l.until.IsZero() && !inWindow(now, l.until) {
		l.revoke()
	}
	return l.revoked
}

func (l *recoveryLease) renew(
	ctx context.Context, record *rl.LeaderElectionRecord,
	write func(context.Context, rl.LeaderElectionRecord) error,
) error {
	l.mu.Lock()
	start := time.Now()
	if record.HolderIdentity != l.Identity() || record.LeaseDurationSeconds <= int(renewDeadline/time.Second) {
		l.revoke()
	}
	expired := l.expired(start)
	l.mu.Unlock()
	if expired {
		return errLeaseExpired
	}
	if err := write(ctx, *record); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	// Starting the interval at acknowledgement would credit a process for
	// time spent suspended while a successful response was waiting.
	until := start.Add(renewDeadline)
	if l.expired(now) || !inWindow(now, until) {
		// A late first acquisition has not started any controllers. The
		// candidate can still obtain a fresh Lease on a later attempt.
		return errLeaseExpired
	}
	l.until = until
	return nil
}

func (l *recoveryLease) wrap(next http.RoundTripper) http.RoundTripper {
	return &leaseTransport{lease: l, next: next}
}

type leaseTransport struct {
	lease *recoveryLease
	next  http.RoundTripper
}

func (t *leaseTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet || req.Method == http.MethodHead {
		return t.next.RoundTrip(req)
	}
	l := t.lease
	l.mu.Lock()
	valid := !l.expired(time.Now()) && !l.until.IsZero()
	until := l.until
	l.mu.Unlock()
	if !valid {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errLeaseExpired
	}

	ctx, cancel := context.WithDeadline(req.Context(), until)
	resp, err := t.next.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = &leaseBody{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

type leaseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *leaseBody) Close() error {
	defer b.cancel()
	return b.ReadCloser.Close()
}
