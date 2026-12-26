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

package sdk

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// TestNewAuditRingBuffer_EmitQueryRoundTrip verifies the SDK ring-buffer
// re-export returns a working in-memory NodeAuditLogger whose emitted events
// are retrievable through Query.
func TestNewAuditRingBuffer_EmitQueryRoundTrip(t *testing.T) {
	logger := NewAuditRingBuffer(16)
	if logger == nil {
		t.Fatal("NewAuditRingBuffer returned nil")
	}

	ctx := context.Background()
	logger.Emit(ctx, audit.AuditEvent{
		Timestamp: time.Now().UTC(),
		Actor:     "alice",
		Resource:  "barrier",
		Action:    "unseal",
		Outcome:   audit.OutcomeSuccess,
	})

	page, err := logger.Query(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(page.Events))
	}
	if got := page.Events[0].Actor; got != "alice" {
		t.Fatalf("actor = %q, want alice", got)
	}
}

// TestNewAuditFileLogger_EmitQueryRoundTrip verifies the SDK file-logger
// re-export returns a working HMAC-chained NodeAuditLogger backed by a file.
func TestNewAuditFileLogger_EmitQueryRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")

	logger, err := NewAuditFileLogger(path)
	if err != nil {
		t.Fatalf("NewAuditFileLogger: %v", err)
	}
	t.Cleanup(func() { _ = logger.Close() })

	ctx := context.Background()
	logger.Emit(ctx, audit.AuditEvent{
		Timestamp: time.Now().UTC(),
		Actor:     "bob",
		Resource:  "keys",
		Action:    "sign",
		Outcome:   audit.OutcomeSuccess,
	})

	page, err := logger.Query(ctx, audit.Filter{})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(page.Events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(page.Events))
	}
	if got := page.Events[0].Actor; got != "bob" {
		t.Fatalf("actor = %q, want bob", got)
	}
}
