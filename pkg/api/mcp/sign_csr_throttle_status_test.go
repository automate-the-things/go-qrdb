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

package mcp

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A throttled ceremony-sign-csr is RESOURCE_EXHAUSTED on MCP.
func TestServiceErrorCode_SignCSRThrottled(t *testing.T) {
	if got := ServiceErrorCode(&service.SignCSRThrottledError{RetryAfter: time.Second}); got != wire.CodeResourceExhausted {
		t.Fatalf("code = %s, want RESOURCE_EXHAUSTED", got)
	}
}
