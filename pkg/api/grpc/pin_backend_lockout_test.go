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

	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
)

// TestWithPINBackend_RawBackendIsThrottled: a raw backend handed straight to
// this transport's WithPINBackend is decorated with the SO PIN lockout, so
// the SO PIN checks its handlers make are still throttled.
func TestWithPINBackend_RawBackendIsThrottled(t *testing.T) {
	srv := NewServer(nil, nil, "127.0.0.1:0", WithPINBackend(pintest.NewSOPINBackend(t)))
	pintest.RequireThrottled(t, srv.pinBackend)
}

// TestWithRegisterPINBackend_RawBackendIsThrottled: the same for the
// registration option the Unix socket transport shares.
func TestWithRegisterPINBackend_RawBackendIsThrottled(t *testing.T) {
	s := &qrdbServiceServer{}
	WithRegisterPINBackend(pintest.NewSOPINBackend(t))(s)
	pintest.RequireThrottled(t, s.pinBackend)
}
