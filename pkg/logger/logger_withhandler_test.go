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

package logger

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// TestNewWithHandler_RoutesThroughInjectedHandler proves the injection seam:
// records emitted via the Logger land in the caller-supplied handler's
// writer, and Component is applied.
func TestNewWithHandler_RoutesThroughInjectedHandler(t *testing.T) {
	var buf bytes.Buffer
	h := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})

	log, err := NewWithHandler(h, LogConfig{Level: "debug", Component: "seam-test"})
	if err != nil {
		t.Fatalf("NewWithHandler: %v", err)
	}
	log.Info("hello", "k", "v")

	out := buf.String()
	if !strings.Contains(out, "hello") || !strings.Contains(out, "seam-test") {
		t.Errorf("injected handler did not receive the record: %s", out)
	}
}

// TestNewWithHandler_NilHandler verifies the error path.
func TestNewWithHandler_NilHandler(t *testing.T) {
	_, err := NewWithHandler(nil, LogConfig{Level: "info"})
	var nilErr *NilHandlerError
	if !errors.As(err, &nilErr) {
		t.Fatalf("expected *NilHandlerError, got %T: %v", err, err)
	}
}

// TestSlog_ReturnsUsableLogger verifies the accessor hands back the live
// slog logger.
func TestSlog_ReturnsUsableLogger(t *testing.T) {
	var buf bytes.Buffer
	h := slog.NewJSONHandler(&buf, nil)
	log, err := NewWithHandler(h, LogConfig{Level: "info"})
	if err != nil {
		t.Fatalf("NewWithHandler: %v", err)
	}
	s := log.Slog()
	if s == nil {
		t.Fatal("Slog() returned nil")
	}
	s.Info("direct")
	if !strings.Contains(buf.String(), "direct") {
		t.Error("Slog() logger did not emit through the injected handler")
	}
}
