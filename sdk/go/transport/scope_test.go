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

package transport

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestIsDataPlanePath(t *testing.T) {
	cases := []struct {
		path string
		want bool
	}{
		{"/kv", true},
		{"/kv/foo", true},
		{"/kv?prefix=x", true},
		{"/ts/query", true},
		{"/vector/search", true},
		{"/vlog/log", true},
		{"/vlog/append", true},
		{"/vlog/cosignatures", true},
		{"/vlog/cosign", true},
		{"/vlog/watches", true},
		{"/v1/rag/ingest", true},
		{"/v1/rag/query", true},
		{"/v1/rag/documents?namespace=x", true},
		{"/v1/ragged", false}, // not a segment boundary
		{"/v1/databases", false},
		{"/v1/tenants", false},
		{"/health", false},
		{"/kvother", false}, // not a segment boundary
	}
	for _, c := range cases {
		if got := IsDataPlanePath(c.path); got != c.want {
			t.Errorf("IsDataPlanePath(%q)=%v want %v", c.path, got, c.want)
		}
	}
}

func TestNormalizeDatabaseScope(t *testing.T) {
	if got := NormalizeDatabaseScope("system"); got != "" {
		t.Errorf("system should normalize to empty, got %q", got)
	}
	if got := NormalizeDatabaseScope(""); got != "" {
		t.Errorf("empty should stay empty, got %q", got)
	}
	if got := NormalizeDatabaseScope("db2"); got != "db2" {
		t.Errorf("db2 should be unchanged, got %q", got)
	}
}

func TestDatabaseUnaryClientInterceptor_AppendsMetadata(t *testing.T) {
	var got []string
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		got = md.Get(DatabaseMetadataKey)
		return nil
	}
	err := DatabaseUnaryClientInterceptor("db2")(
		context.Background(), "/qrdb.v1.QRDBService/Put", nil, nil, nil, invoker)
	if err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	if len(got) != 1 || got[0] != "db2" {
		t.Fatalf("expected metadata [db2], got %v", got)
	}
}

func TestDatabaseStreamClientInterceptor_AppendsMetadata(t *testing.T) {
	var got []string
	streamer := func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
		md, _ := metadata.FromOutgoingContext(ctx)
		got = md.Get(DatabaseMetadataKey)
		return nil, nil
	}
	_, err := DatabaseStreamClientInterceptor("db2")(
		context.Background(), &grpc.StreamDesc{}, nil, "/qrdb.v1.QRDBService/Watch", streamer)
	if err != nil {
		t.Fatalf("interceptor error: %v", err)
	}
	if len(got) != 1 || got[0] != "db2" {
		t.Fatalf("expected metadata [db2], got %v", got)
	}
}
