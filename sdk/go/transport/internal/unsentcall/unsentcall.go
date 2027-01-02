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

// Package unsentcall marks the failure of a gRPC call that never left the
// client.
//
// gRPC reports a call that found no connection and a call whose answer was
// lost with the same code, Unavailable. The first cannot have changed
// anything on the server; the second may have. Only their message text differs
// in the status, so the difference is read from the call itself: a call that
// was given a stream has a peer, and one that never was has none.
package unsentcall

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// UnaryClientInterceptor returns an interceptor that wraps the error of a call
// that was never sent to address in *transport.ConnectionError. The gRPC status
// stays readable through the wrapper. Every other outcome passes unchanged, a
// lost answer among them.
//
// It has to be the innermost interceptor: an error another interceptor returns
// without making the call is not a connection failure.
func UnaryClientInterceptor(address string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var p peer.Peer
		err := invoker(ctx, method, req, reply, cc, append(opts[:len(opts):len(opts)], grpc.Peer(&p))...)
		if err == nil || p.Addr != nil {
			return err
		}
		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			return &transport.ConnectionError{Address: address, Err: err}
		default:
			return err
		}
	}
}
