// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package credentials

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRetrieveManual_CancelDeregistersWaiter verifies that a manual-credential
// retrieve cancelled before submission deregisters its waiter (so a later
// submit does not copy the credential into an abandoned channel) and that the
// service remains correct afterward.
func TestRetrieveManual_CancelDeregistersWaiter(t *testing.T) {
	svc, err := NewCredentialService(
		&Config{Strategy: StrategyManual}, nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, e := svc.retrieveBytes(ctx, "db")
		done <- e
	}()

	// Wait until the slow-path waiter is registered.
	require.Eventually(t, func() bool {
		svc.waitersMu.Lock()
		defer svc.waitersMu.Unlock()
		return len(svc.waiters["db"]) == 1
	}, 2*time.Second, time.Millisecond, "waiter was never registered")

	cancel()
	if e := <-done; e == nil {
		t.Fatal("expected a context error from the cancelled retrieve")
	}

	// The waiter must be deregistered on cancellation.
	svc.waitersMu.Lock()
	n := len(svc.waiters["db"])
	svc.waitersMu.Unlock()
	if n != 0 {
		t.Fatalf("waiter not deregistered after cancel: %d remain", n)
	}

	// A subsequent submit must not panic, and the credential is retrievable.
	if e := svc.SubmitCredential(context.Background(), "db", []byte("secret")); e != nil {
		t.Fatalf("SubmitCredential: %v", e)
	}
	got, e := svc.retrieveBytes(context.Background(), "db")
	if e != nil {
		t.Fatalf("RetrieveCredential: %v", e)
	}
	if string(got) != "secret" {
		t.Errorf("retrieved %q, want %q", got, "secret")
	}
}
