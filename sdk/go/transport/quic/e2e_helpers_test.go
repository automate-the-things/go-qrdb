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
	"errors"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// mustMarshal marshals m or panics. Used in test responders to keep them
// readable when canned protobuf responses are required.
func mustMarshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

// mustMarshalHealthOK returns a minimal HealthResponse{Status:"ok"} payload.
// Used by the harness so the SDK's Connect() health check succeeds.
func mustMarshalHealthOK() []byte {
	return mustMarshal(&pb.HealthResponse{Status: "ok", Leader: true})
}

// errorAs is a thin wrapper around errors.As that returns the boolean
// result, kept here so tests read cleanly without repeated `var ce *T`
// boilerplate. The target argument must be a non-nil pointer-to-pointer
// to a concrete error type, matching the errors.As contract.
func errorAs(err error, target any) bool {
	return errors.As(err, target)
}

// stubDocResponse returns a *pb.DocumentResponse with the supplied
// Document string and id. Used by tests that need to exercise the
// SDK's JSON-document unmarshal path after a successful proto unmarshal.
func stubDocResponse(document string, id uint64) *pb.DocumentResponse {
	return &pb.DocumentResponse{Id: id, Document: document}
}
