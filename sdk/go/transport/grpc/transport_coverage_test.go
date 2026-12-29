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
	if len(result) != 2 {
		t.Fatalf("got %d entries", len(result))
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
// applyReadMetadata / applyWriteMetadata coverage
// ===========================================================================

func TestGRPCMetadata_AllOptions(t *testing.T) {
	kvSvc := newMockKVService()
	_ = kvSvc.Put(context.Background(), "k", []byte("v"))
	tr, cleanup := connectTransport(t, kvSvc, newMockAdminService())
	defer cleanup()

	// Exercise all branches of applyReadMetadata.
	if _, err := tr.Get(context.Background(), "k",
		transport.WithConsistency(transport.ConsistencyLinearizable),
		transport.WithReadTimeout(100),
		transport.WithAllowStale(),
	); err != nil {
		t.Fatalf("Get: %v", err)
	}

	// Exercise write metadata.
	if err := tr.Put(context.Background(), "k", []byte("v"),
		transport.WithWriteMode(transport.WriteModeBatched)); err != nil {
		t.Fatalf("Put: %v", err)
	}
}
