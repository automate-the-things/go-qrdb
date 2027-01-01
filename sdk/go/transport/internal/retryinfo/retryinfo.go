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

// Package retryinfo reads the retry delay a gRPC status names, for the
// transports that speak gRPC (gRPC over TCP and the Unix socket).
package retryinfo

import (
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

// Delay returns the delay of the first google.rpc.RetryInfo detail st
// carries, and zero when it carries none or one whose delay is not valid.
func Delay(st *status.Status) time.Duration {
	for _, detail := range st.Details() {
		ri, ok := detail.(*errdetails.RetryInfo)
		if !ok {
			continue
		}
		if ri.GetRetryDelay().CheckValid() != nil {
			return 0
		}
		return ri.GetRetryDelay().AsDuration()
	}
	return 0
}
