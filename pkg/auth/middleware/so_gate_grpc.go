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

package middleware

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

// SOGateUnaryInterceptor applies gate to every unary RPC whose
// (qrdb.v1.permission) option is in SOPermissions. It must run AFTER the
// AuthMiddleware's UnaryInterceptor, which binds the identity it reads. The
// PIN travels in the SOPINMetadataKey metadata entry and is read only from a
// TLS connection. The gRPC and Unix socket servers both install it.
func SOGateUnaryInterceptor(gate *SOGate) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, err := enforceSOGateGRPC(ctx, gate, info.FullMethod)
		defer WipeSOFactor(ctx)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// SOGateStreamInterceptor is SOGateUnaryInterceptor for streaming RPCs.
func SOGateStreamInterceptor(gate *SOGate) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, err := enforceSOGateGRPC(ss.Context(), gate, info.FullMethod)
		defer WipeSOFactor(ctx)
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
	}
}

// enforceSOGateGRPC binds the gRPC request's SO factor and enforces the gate
// for fullMethod's permission. A method without a permission mapping never
// reaches here past the auth interceptor, and is not SO-gated.
func enforceSOGateGRPC(ctx context.Context, gate *SOGate, fullMethod string) (context.Context, error) {
	perm, ok := LookupGRPCFromDescriptor(fullMethod)
	if !ok {
		return ctx, nil
	}
	var (
		clientIP string
		isSecure bool
		pin      []byte
	)
	if p, ok := peer.FromContext(ctx); ok {
		if p.Addr != nil {
			clientIP = p.Addr.String()
		}
		_, isSecure = p.AuthInfo.(credentials.TLSInfo)
	}
	if isSecure {
		if vals := metadata.ValueFromIncomingContext(ctx, SOPINMetadataKey); len(vals) > 0 && vals[0] != "" {
			pin = []byte(vals[0])
		}
	}
	ctx = WithSOFactor(ctx, NewSOFactor(ctx, pin, isSecure, clientIP))
	if err := gate.Enforce(ctx, perm, fullMethod, "call"); err != nil {
		return ctx, GRPCError(err, codes.Unavailable)
	}
	return ctx, nil
}
