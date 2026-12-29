// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"fmt"
	"time"
)

// Eventually polls fn until it returns nil or the timeout expires. It returns
// the last error so a caller can put the failing state in the test output.
func Eventually(ctx context.Context, timeout, interval time.Duration, fn func(context.Context) error) error {
	deadline := time.Now().Add(timeout)
	var last error
	for {
		err := fn(ctx)
		if err == nil {
			return nil
		}
		last = err
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s: %w", timeout, last)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}
