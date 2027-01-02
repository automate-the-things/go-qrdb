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
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
)

// refusalDetail returns the structured refusal err carries (errclass.Refusal)
// -- a node that holds no replica of the database, a follower refusing a
// write, a leadership transfer that timed out, a conditional factor add whose
// condition failed -- as a
// google.rpc.ErrorInfo detail. Any other error carries none.
func refusalDetail(err error) *errdetails.ErrorInfo {
	reason, md, ok := errclass.Refusal(err)
	if !ok {
		return nil
	}
	return &errdetails.ErrorInfo{Domain: replicaforward.ErrorDomain, Reason: reason, Metadata: md}
}

// refusalFromStatus returns the reason and metadata of the replica refusal st
// carries, if any.
func refusalFromStatus(st *status.Status) (reason string, md map[string]string, ok bool) {
	for _, d := range st.Details() {
		if info, isInfo := d.(*errdetails.ErrorInfo); isInfo && info.GetDomain() == replicaforward.ErrorDomain {
			return info.GetReason(), info.GetMetadata(), true
		}
	}
	return "", nil, false
}
