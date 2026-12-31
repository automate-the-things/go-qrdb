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

	"google.golang.org/grpc/metadata"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// Scan / Exists / Capabilities success tests
// ===========================================================================

func TestGRPCScan_Success(t *testing.T) {
	kvSvc := newMockKVService()
	_ = kvSvc.Put(context.Background(), "a", []byte("1"))
	_ = kvSvc.Put(context.Background(), "b", []byte("2"))
	tr, cleanup := connectTransport(t, kvSvc, newMockAdminService())
	defer cleanup()

	result, err := tr.Scan(context.Background(), "")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(result) != 2 || string(result["a"]) != "1" || string(result["b"]) != "2" {
		t.Fatalf("Scan = %q, want a=1 and b=2", result)
	}
}

func TestGRPCCapabilities_Success(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	caps, err := tr.Capabilities(context.Background())
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if !caps.KV {
		t.Fatal("expected KV capability")
	}
	if caps.WireVersion != capabilities.WireVersion {
		t.Fatalf("WireVersion = %d, want %d", caps.WireVersion, capabilities.WireVersion)
	}
}

// TestGRPCCapabilities_RAG: RAG reaches the SDK as the node reports it,
// both ways, through the real gRPC server.
func TestGRPCCapabilities_RAG(t *testing.T) {
	for _, want := range []bool{true, false} {
		admin := newMockAdminService()
		admin.rag = want
		tr, cleanup := connectTransport(t, newMockKVService(), admin)
		caps, err := tr.Capabilities(context.Background())
		cleanup()
		if err != nil {
			t.Fatalf("Capabilities (rag=%v): %v", want, err)
		}
		if caps.RAG != want {
			t.Fatalf("RAG = %v, want %v", caps.RAG, want)
		}
	}
}

// ===========================================================================
// Read and write options travel as request metadata (applyReadMetadata /
// applyWriteMetadata)
// ===========================================================================

func TestGRPCMetadata_AllOptions(t *testing.T) {
	kvSvc := newMockKVService()
	_ = kvSvc.Put(context.Background(), "k", []byte("v"))
	tr, cleanup := connectTransport(t, kvSvc, newMockAdminService())
	defer cleanup()

	wantMetadata := func(ctx context.Context, want map[string]string) {
		t.Helper()
		md, _ := metadata.FromOutgoingContext(ctx)
		for key, value := range want {
			if got := md.Get(key); len(got) != 1 || got[0] != value {
				t.Errorf("metadata %s = %q, want exactly %q", key, got, value)
			}
		}
	}

	// Every read option sets its own header, and the server accepts them.
	readOpts := []transport.ReadOption{
		transport.WithConsistency(transport.ConsistencyLinearizable),
		transport.WithReadTimeout(100),
		transport.WithAllowStale(),
	}
	wantMetadata(applyReadMetadata(context.Background(), readOpts...), map[string]string{
		"x-qrdb-consistency":  transport.ConsistencyLinearizable.String(),
		"x-qrdb-read-timeout": "100",
		"x-qrdb-allow-stale":  "true",
	})
	got, err := tr.Get(context.Background(), "k", readOpts...)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("Get = %q, want v", got)
	}

	// The write mode sets its header, and the write reaches the store.
	mode := transport.WithWriteMode(transport.WriteModeBatched)
	wantMetadata(applyWriteMetadata(context.Background(), mode), map[string]string{
		"x-qrdb-write-mode": transport.WriteModeBatched.String(),
	})
	if err := tr.Put(context.Background(), "k", []byte("v2"), mode); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if string(kvSvc.Store["k"]) != "v2" {
		t.Fatalf("stored value = %q, want v2", kvSvc.Store["k"])
	}
}
