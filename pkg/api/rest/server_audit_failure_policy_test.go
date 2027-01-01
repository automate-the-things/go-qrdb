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

// The audit failure posture reaching the SO dual-factor middleware
// (go-qrdb#445).
//
// NO BUILD CONSTRAINT, deliberately, unlike server_options_test.go beside it.
// This is the wiring half of a security property that ships in every build,
// and it uses nothing but NewServer and pkg/audit, so it straddles no tag.

package rest

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

// TestWithAuditFailurePolicy_Applied: the operator's posture reaches the
// server that installs SOMiddleware.
func TestWithAuditFailurePolicy_Applied(t *testing.T) {
	srv := NewServer(nil, nil, ":0", WithAuditFailurePolicy(audit.FailOpen))
	if srv.auditFailure != audit.FailOpen {
		t.Fatalf("auditFailure = %v, want audit.FailOpen", srv.auditFailure)
	}
}

// TestWithAuditFailurePolicy_DefaultIsFailClosed asserts the DEFAULT directly
// rather than inheriting it from the option that sets it. A server built
// without the option -- by an embedder, a test, or a future constructor nobody
// remembered to update -- must gate rather than serve unrecorded.
func TestWithAuditFailurePolicy_DefaultIsFailClosed(t *testing.T) {
	srv := NewServer(nil, nil, ":0")
	if srv.auditFailure != audit.FailClosed {
		t.Fatalf("an unset posture is %v, want audit.FailClosed", srv.auditFailure)
	}
}
