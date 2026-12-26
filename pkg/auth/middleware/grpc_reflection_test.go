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
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// reflectionMethods are the server-reflection RPCs of both published
// versions. A server that registers reflection answers them with its whole
// schema -- every service, method and message type.
var reflectionMethods = []string{
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
}

// TestReflectionIsNotAnonymous: server reflection used to be exempt from
// authentication and authorization, so a composer that registered it
// exposed the node's whole gRPC schema to any caller with no credentials.
// qrdb registers no reflection service; one that is registered must be
// authenticated like any other method, or declared public explicitly.
func TestReflectionIsNotAnonymous(t *testing.T) {
	m := newTestMiddleware(&mockAuthorizer{}, WithAuthenticator(failingAuthenticator{}))
	unary := m.UnaryInterceptor()
	stream := m.StreamInterceptor()

	for _, method := range reflectionMethods {
		_, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) {
				t.Fatalf("anonymous unary %s reached the handler", method)
				return nil, nil
			})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("anonymous unary %s: %v, want Unauthenticated", method, err)
		}

		err = stream(nil, &boostServerStream{ctx: context.Background()}, &grpc.StreamServerInfo{FullMethod: method},
			func(any, grpc.ServerStream) error {
				t.Fatalf("anonymous stream %s reached the handler", method)
				return nil
			})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("anonymous stream %s: %v, want Unauthenticated", method, err)
		}
	}
}

// TestReflectionCanBeDeclaredPublic: a composer that wants reflection
// anonymous says so explicitly through RegisterPublicGRPCMethods, the same
// declaration every other public method needs.
func TestReflectionCanBeDeclaredPublic(t *testing.T) {
	m := newTestMiddleware(&mockAuthorizer{}, WithAuthenticator(failingAuthenticator{}))
	if err := m.RegisterPublicGRPCMethods(reflectionMethods[:1]); err != nil {
		t.Fatalf("RegisterPublicGRPCMethods: %v", err)
	}
	called := false
	err := m.StreamInterceptor()(nil, &boostServerStream{ctx: context.Background()},
		&grpc.StreamServerInfo{FullMethod: reflectionMethods[0]},
		func(any, grpc.ServerStream) error { called = true; return nil })
	if err != nil || !called {
		t.Fatalf("declared-public reflection: called=%v err=%v", called, err)
	}
}
