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

package server

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/moduletest"
)

// refusalLog is an audit log that keeps the denied entries.
type refusalLog struct {
	mu     sync.Mutex
	denied []audit.Entry
}

func (l *refusalLog) Log(_ context.Context, e *audit.Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e.Result == audit.ResultDenied {
		l.denied = append(l.denied, *e)
	}
	return nil
}

func (l *refusalLog) Close() error { return nil }

// take returns the denied entries logged since the last take.
func (l *refusalLog) take() []audit.Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.denied
	l.denied = nil
	return out
}

// throttleOutcome is got in the common vocabulary: restCall and mcpCall
// return a throttled call as their transport's own answer.
func throttleOutcome(got callOutcome) callOutcome {
	answer := string(got)
	if strings.HasPrefix(answer, "REST 429 ") ||
		(strings.HasPrefix(answer, "MCP tool error ") && strings.Contains(answer, "rate limit exceeded")) {
		return callThrottled
	}
	return got
}

// TestModuleRequestPolicy_OneRuleSameOnEveryTransport: one rate-limit rule on
// a module's method governs it the same way on gRPC, Unix, REST, QUIC and
// MCP. On a node serving all five, whichever transport carries the caller's
// one allowed call, the next call is throttled on that transport and on every
// other, so all five draw on one bucket. Each refusal comes before the
// module's handler and leaves one audit record, which names the method and
// the transport that carried the call.
func TestModuleRequestPolicy_OneRuleSameOnEveryTransport(t *testing.T) {
	transports := []struct {
		name    string // key of unaryCalls
		audited authmw.Transport
	}{
		{"gRPC", authmw.TransportGRPC},
		{"unix", authmw.TransportUnix},
		{"REST", authmw.TransportREST},
		{"QUIC", authmw.TransportQUIC},
		{"MCP", authmw.TransportMCP},
	}
	for _, first := range transports {
		t.Run("first call over "+first.name, func(t *testing.T) {
			log := &refusalLog{}
			mw := ruledMiddleware(t, moduletest.GetMethod)
			authmw.WithAuditLogger(log)(mw)
			n := startRuledNode(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true}, mw)
			calls := n.unaryCalls()
			if len(calls) != len(transports) {
				t.Fatalf("the node has %d transports, the test calls %d", len(calls), len(transports))
			}

			if w, got := calls[first.name](t, n.reader, moduletest.GetMethod); got != callServed || w.Subject != descriptorReader {
				t.Fatalf("first call = %+v, %s, want served as %s", w, got, descriptorReader)
			}
			if denied := log.take(); len(denied) != 0 {
				t.Fatalf("the served call left %d refusals in the audit log: %+v", len(denied), denied)
			}

			for _, next := range transports {
				if _, got := calls[next.name](t, n.reader, moduletest.GetMethod); throttleOutcome(got) != callThrottled {
					t.Errorf("next call over %s: %s, want throttled", next.name, got)
				}
				denied := log.take()
				if len(denied) != 1 {
					t.Errorf("the refusal over %s left %d audit records, want 1: %+v", next.name, len(denied), denied)
					continue
				}
				e := denied[0]
				if e.Metadata["method"] != moduletest.GetMethod || e.Metadata["transport"] != string(next.audited) ||
					e.Subject != descriptorReader || e.TenantID != descriptorTenant {
					t.Errorf("audit record of the refusal over %s = %+v, want %s over %s by %s of %s",
						next.name, e, moduletest.GetMethod, next.audited, descriptorReader, descriptorTenant)
				}
			}
			if runs := n.module.Calls(moduletest.GetMethod); runs != 1 {
				t.Errorf("the handler ran %d times, want once", runs)
			}
		})
	}
}
