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

package quic

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A throttled ceremony-sign-csr is StatusResourceExhausted on QUIC.
func TestMapServiceError_SignCSRThrottled(t *testing.T) {
	if got, _ := mapServiceError(&service.SignCSRThrottledError{RetryAfter: time.Second}); got != wire.StatusResourceExhausted {
		t.Fatalf("status = %d, want StatusResourceExhausted", got)
	}
}
