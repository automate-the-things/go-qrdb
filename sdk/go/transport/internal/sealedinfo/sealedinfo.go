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

// Package sealedinfo recognises the sealed-barrier refusal a gRPC status
// carries, for the transports that speak gRPC (gRPC over TCP and the Unix
// socket).
package sealedinfo

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
)

// Sealed reports whether st is the sealed node's refusal: codes.Unavailable
// carrying a google.rpc.ErrorInfo detail in the qrdb domain with reason
// SEALED. The code alone is not enough — Unavailable also means a node that
// is draining or unreachable — so the detail is what makes it this error.
func Sealed(st *status.Status) bool {
	if st.Code() != codes.Unavailable {
		return false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		if info.GetDomain() == sealedwindow.ErrorDomain && info.GetReason() == sealedwindow.ReasonSealed {
			return true
		}
	}
	return false
}
