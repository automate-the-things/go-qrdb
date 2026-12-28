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
	"context"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
)

// ClientLimitUnaryInterceptor admits every unary call through l, keyed by
// the call's client address, before any other interceptor runs (go-qrdb#1197).
// A refused call fails with codes.ResourceExhausted and a RetryInfo detail.
// A call l already charged at the HTTP boundary (clientlimit.Limiter.HTTPOnce,
// a gRPC-Web call) is not charged again. On a nil Limiter it passes every
// call through.
func ClientLimitUnaryInterceptor(l *clientlimit.Limiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := admitClient(ctx, l); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// ClientLimitStreamInterceptor is ClientLimitUnaryInterceptor for streams:
// opening a stream is one request.
func ClientLimitStreamInterceptor(l *clientlimit.Limiter) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := admitClient(ss.Context(), l); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func admitClient(ctx context.Context, l *clientlimit.Limiter) error {
	if l == nil || l.Admitted(ctx) {
		return nil
	}
	var addr net.Addr
	if p, ok := peer.FromContext(ctx); ok {
		addr = p.Addr
	}
	md, _ := metadata.FromIncomingContext(ctx)
	return mapServiceError(l.Admit(addr, md.Get))
}
