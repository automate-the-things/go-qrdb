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

package audit

import "context"

// NoopLogger silently discards all audit events. It is returned by New when
// auditing is disabled or when no backends are configured. Embedded consumers
// that do not require audit functionality can use NoopLogger directly.
type NoopLogger struct{}

// NewNoopLogger returns a NoopLogger.
func NewNoopLogger() *NoopLogger { return &NoopLogger{} }

// Emit discards the event and reports success.
//
// Nil is the truthful answer, not a stub: discarding IS this sink's
// durability boundary. An operator who configures no audit backend has
// chosen to keep no trail, and a middleware that fails closed on audit write
// failure must not refuse every request because of that choice.
func (n *NoopLogger) Emit(_ context.Context, _ AuditEvent) error { return nil }

// Query returns an empty page with Total -1.
func (n *NoopLogger) Query(_ context.Context, _ Filter) (*Page, error) {
	return &Page{Total: -1}, nil
}

// Close is a no-op.
func (n *NoopLogger) Close() error { return nil }

// Compile-time interface assertion.
var _ AuditLogger = (*NoopLogger)(nil)
