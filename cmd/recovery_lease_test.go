// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	rl "k8s.io/client-go/tools/leaderelection/resourcelock"
)

type simulatedLease struct {
	rl.Interface
	holder string
	err    error
	sent   int
	during func()
}

func (*simulatedLease) Identity() string { return "pod/one" }

func (s *simulatedLease) Get(context.Context) (*rl.LeaderElectionRecord, []byte, error) {
	return &rl.LeaderElectionRecord{HolderIdentity: s.holder}, nil, s.err
}

//nolint:gocritic // The resource lock interface passes the record by value.
func (s *simulatedLease) Create(ctx context.Context, record rl.LeaderElectionRecord) error {
	return s.Update(ctx, record)
}

func (s *simulatedLease) Update(context.Context, rl.LeaderElectionRecord) error {
	s.sent++
	if s.during != nil {
		s.during()
	}
	return s.err
}

type echoTransport struct {
	sent     int
	deadline time.Time
}

func (e *echoTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	e.sent++
	e.deadline, _ = req.Context().Deadline()
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func tryWrite(t *testing.T, rt http.RoundTripper, method string, allowed bool) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "https://example.test/", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := rt.RoundTrip(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if allowed && err != nil || !allowed && !errors.Is(err, errLeaseExpired) {
		t.Fatalf("%s allowed %v, error %v", method, allowed, err)
	}
}

func TestRecoveryLeaseSuspension(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		lock := &simulatedLease{}
		guard := &recoveryLease{Interface: lock, stop: make(chan struct{})}
		base := &echoTransport{}
		client := guard.wrap(base)
		own := rl.LeaderElectionRecord{HolderIdentity: lock.Identity(), LeaseDurationSeconds: 15}
		tryWrite(t, client, http.MethodGet, true)
		tryWrite(t, client, http.MethodPatch, false)
		lock.during = func() { time.Sleep(3 * time.Second) }
		if err := guard.Create(t.Context(), own); err != nil {
			t.Fatal(err)
		}
		tryWrite(t, client, http.MethodPatch, true)
		if !base.deadline.Equal(start.Add(renewDeadline)) {
			t.Fatal("delayed acknowledgement extended write window")
		}
		lock.during = nil
		time.Sleep(2 * time.Second)
		if err := guard.Update(t.Context(), own); err != nil {
			t.Fatal(err)
		}
		time.Sleep(8 * time.Second)
		lock.err = context.DeadlineExceeded
		if err := guard.Update(t.Context(), own); !errors.Is(err, lock.err) {
			t.Fatalf("renew failure: %v", err)
		}
		tryWrite(t, client, http.MethodPost, true)
		lock.err = nil
		time.Sleep(2 * time.Second)
		for _, method := range []string{http.MethodPatch, http.MethodPost, http.MethodPut, http.MethodDelete} {
			tryWrite(t, client, method, false)
		}
		if err := guard.Update(t.Context(), own); !errors.Is(err, errLeaseExpired) {
			t.Fatalf("old leader renewed: %v", err)
		}
		if err := guard.Create(t.Context(), own); !errors.Is(err, errLeaseExpired) {
			t.Fatalf("old leader reacquired: %v", err)
		}
		tryWrite(t, client, http.MethodGet, true)
		if base.sent != 4 || lock.sent != 3 {
			t.Fatalf("requests through guard %d, lease writes %d", base.sent, lock.sent)
		}
	})
}

func TestRecoveryLeaseRevocation(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"foreign", "deleted", "during-renew", "first-ack-too-late", "wrong-identity", "released"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				lock := &simulatedLease{holder: "peer"}
				guard := &recoveryLease{Interface: lock, stop: make(chan struct{})}
				own := rl.LeaderElectionRecord{HolderIdentity: lock.Identity(), LeaseDurationSeconds: 15}
				if _, _, err := guard.Get(t.Context()); err != nil {
					t.Fatal(err)
				}
				if mode == "first-ack-too-late" {
					lock.during = func() { time.Sleep(renewDeadline) }
					if err := guard.Update(t.Context(), own); !errors.Is(err, errLeaseExpired) {
						t.Fatal("accepted expired response")
					}
				}
				if mode != "first-ack-too-late" {
					if err := guard.Update(t.Context(), own); err != nil {
						t.Fatal(err)
					}
				}
				switch mode {
				case "foreign", "deleted":
					if mode == "deleted" {
						lock.err = apierrors.NewNotFound(schema.GroupResource{Resource: "leases"}, "test")
					}
					if _, _, err := guard.Get(t.Context()); !errors.Is(err, lock.err) {
						t.Fatal(err)
					}
					lock.err = nil
				case "during-renew":
					time.Sleep(9 * time.Second)
					lock.during = func() { time.Sleep(2 * time.Second) }
					if err := guard.Update(t.Context(), own); !errors.Is(err, errLeaseExpired) {
						t.Fatal("renewal crossed a gap")
					}
				case "wrong-identity", "released":
					other := own
					other.HolderIdentity = ""
					if mode == "wrong-identity" {
						other.HolderIdentity = "other"
					}
					if err := guard.Update(t.Context(), other); !errors.Is(err, errLeaseExpired) {
						t.Fatal("unexpected renewal")
					}
				}
				tryWrite(t, guard.wrap(&echoTransport{}), http.MethodPut, false)
				lock.during = nil
				if mode == "first-ack-too-late" {
					if err := guard.Update(t.Context(), own); err != nil {
						t.Fatalf("standby could not retry an unacknowledged initial claim: %v", err)
					}
					tryWrite(t, guard.wrap(&echoTransport{}), http.MethodPut, true)
					return
				}
				if err := guard.Update(t.Context(), own); !errors.Is(err, errLeaseExpired) {
					t.Fatalf("reopened revoked authority: %v", err)
				}
				if err := guard.Start(t.Context()); !errors.Is(err, errLeaseExpired) {
					t.Fatal("manager did not stop")
				}
			})
		})
	}
}

type testRequestBody struct {
	io.ReadCloser
	closed bool
}

func (b *testRequestBody) Close() error { b.closed = true; return b.ReadCloser.Close() }

func TestLeaseRejectsAndClosesBody(t *testing.T) {
	t.Parallel()
	body := &testRequestBody{ReadCloser: io.NopCloser(strings.NewReader("command"))}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://example.test/apply", body)
	if err != nil {
		t.Fatal(err)
	}
	guard := &recoveryLease{stop: make(chan struct{})}
	resp, err := guard.wrap(&echoTransport{}).RoundTrip(request)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, errLeaseExpired) || !body.closed {
		t.Fatalf("body closed: %v, error %v", body.closed, err)
	}
}
