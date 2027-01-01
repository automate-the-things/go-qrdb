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
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The metadata's database is bound as the canonical tenant.DatabaseFromContext
// scope too, so context-scoped services (the RAG store) see the same database
// on gRPC and Unix as on QUIC and MCP.
func TestDatabaseScopeUnaryInterceptor_BindsCanonicalScope(t *testing.T) {
	var canonical string
	handler := func(ctx context.Context, _ any) (any, error) {
		canonical = tenant.DatabaseFromContext(ctx)
		return nil, nil
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(MetadataDatabase, "db2"))
	if _, err := DatabaseScopeUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{}, handler); err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	if canonical != "db2" {
		t.Fatalf("tenant.DatabaseFromContext = %q, want db2", canonical)
	}
}
