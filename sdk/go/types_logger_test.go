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
	"testing"
)

// TestLoggerContextRoundTrip verifies that LoggerFromContext returns the
// exact logger attached by ContextWithLogger.
func TestLoggerContextRoundTrip(t *testing.T) {
	log, err := NewLogger(DefaultLogConfig())
	if err != nil {
		t.Fatalf("NewLogger: %v", err)
	}

	ctx := ContextWithLogger(context.Background(), log)

	got := LoggerFromContext(ctx)
	if got != log {
		t.Errorf("LoggerFromContext = %p, want the attached logger %p", got, log)
	}
}

// TestContextWithLoggerNilContext verifies that a nil context is treated as
// context.Background() rather than panicking.
func TestContextWithLoggerNilContext(t *testing.T) {
	log, err := NewLogger(DefaultLogConfig())
	if err != nil {
		t.Fatalf("NewLogger: %v", err)
	}

	//nolint:staticcheck // intentionally passing nil to exercise the guard
	ctx := ContextWithLogger(nil, log)
	if ctx == nil {
		t.Fatal("ContextWithLogger(nil, log) returned nil context")
	}
	if got := LoggerFromContext(ctx); got != log {
		t.Errorf("LoggerFromContext = %p, want the attached logger %p", got, log)
	}
}
