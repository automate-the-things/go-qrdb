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

package grpc

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// A throttled ceremony-sign-csr is RESOURCE_EXHAUSTED on the gRPC and Unix
// service (mapServiceError, which CeremonySignCSR calls) and through the
// shared classifier MCP renders.
func TestMapServiceError_SignCSRThrottled(t *testing.T) {
	err := &service.SignCSRThrottledError{RetryAfter: time.Second}
	if got := status.Code(mapServiceError(err)); got != codes.ResourceExhausted {
		t.Fatalf("mapServiceError code = %v, want ResourceExhausted", got)
	}
	if got := ServiceErrorCode(err); got != codes.ResourceExhausted {
		t.Fatalf("ServiceErrorCode = %v, want ResourceExhausted", got)
	}
}
