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

import (
	"context"
	"log/slog"
	"time"
)

// SlogSink mirrors every audit event to the default slog logger at Info level.
// Each event is emitted as structured slog attributes so that operators can
// grep for audit events in the operational log stream without needing to query
// the audit file separately.
type SlogSink struct {
	logger *slog.Logger
}

// NewSlogSink returns a SlogSink that writes to the default slog logger.
func NewSlogSink() *SlogSink {
	return &SlogSink{logger: slog.Default()}
}

// NewSlogSinkWith returns a SlogSink that writes to the provided logger.
func NewSlogSinkWith(l *slog.Logger) *SlogSink {
	return &SlogSink{logger: l}
}

// Emit mirrors ev to slog and reports success. It is synchronous and does not
// block callers beyond the slog handler's own latency.
//
// It always returns nil because slog.Logger.LogAttrs reports nothing: a
// handler that fails to write has already swallowed the failure before this
// sink could see it. Inventing an error here would be a guess, and a sink
// that guesses is worse than one that states its limit -- which is why the
// durable record is ChainFileLogger's job and this sink mirrors.
func (s *SlogSink) Emit(_ context.Context, ev AuditEvent) error {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	attrs := []slog.Attr{
		slog.Time("timestamp", ev.Timestamp),
		slog.String("actor", ev.Actor),
		slog.String("resource", ev.Resource),
		slog.String("action", ev.Action),
		slog.String("outcome", ev.Outcome),
	}
	if ev.TenantID != "" {
		attrs = append(attrs, slog.String("tenant_id", ev.TenantID))
	}
	if ev.Role != "" {
		attrs = append(attrs, slog.String("role", ev.Role))
	}
	if ev.ClientIP != "" {
		attrs = append(attrs, slog.String("client_ip", ev.ClientIP))
	}
	if ev.RequestID != "" {
		attrs = append(attrs, slog.String("request_id", ev.RequestID))
	}
	if len(ev.Attributes) > 0 {
		attrs = append(attrs, slog.Any("attributes", ev.Attributes))
	}

	s.logger.LogAttrs(context.Background(), slog.LevelInfo, "audit", attrs...)
	return nil
}

// Query returns an empty page; the slog sink does not store events.
func (s *SlogSink) Query(_ context.Context, _ Filter) (*Page, error) {
	return &Page{Total: -1}, nil
}

// Close is a no-op; the slog sink holds no external resources.
func (s *SlogSink) Close() error { return nil }
