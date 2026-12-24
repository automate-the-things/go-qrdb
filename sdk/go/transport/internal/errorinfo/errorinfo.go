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

// Package errorinfo reads the structured refusal a gRPC status carries, for
// the transports that speak gRPC (gRPC over TCP and the Unix socket).
package errorinfo

import (
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

// Refusal returns the reason and metadata of the first google.rpc.ErrorInfo
// detail in st whose domain is domain, or empty values when st carries none.
// A detail in another domain is some other system's vocabulary and is skipped.
func Refusal(st *status.Status, domain string) (string, map[string]string) {
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.GetDomain() != domain {
			continue
		}
		return info.GetReason(), info.GetMetadata()
	}
	return "", nil
}
