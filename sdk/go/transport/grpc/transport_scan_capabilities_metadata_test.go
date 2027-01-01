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
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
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

// metadataKVService keeps the request metadata that reached the server with
// each Get and Put, and answers from the shared in-memory store.
type metadataKVService struct {
	*mockKVService
	gets, puts []metadata.MD
}

func (s *metadataKVService) Get(ctx context.Context, key string) ([]byte, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	s.gets = append(s.gets, md)
	return s.mockKVService.Get(ctx, key)
}

func (s *metadataKVService) GetWithConsistency(ctx context.Context, key string, _ consistency.ReadOptions) ([]byte, error) {
	return s.Get(ctx, key)
}

func (s *metadataKVService) Put(ctx context.Context, key string, value []byte) error {
	md, _ := metadata.FromIncomingContext(ctx)
	s.puts = append(s.puts, md)
	return s.mockKVService.Put(ctx, key, value)
}

func (s *metadataKVService) PutWithMode(ctx context.Context, key string, value []byte, _ writemode.Mode) error {
	return s.Put(ctx, key, value)
}

func TestGRPCMetadata_AllOptions(t *testing.T) {
	kvSvc := &metadataKVService{mockKVService: newMockKVService()}
	kvSvc.Store["k"] = []byte("v")
	tr, cleanup := connectTransport(t, kvSvc, newMockAdminService())
	defer cleanup()

	// wantMetadata requires that one call reached the server, with the wanted
	// headers.
	wantMetadata := func(calls []metadata.MD, want map[string]string) {
		t.Helper()
		if len(calls) != 1 {
			t.Fatalf("server received %d calls, want exactly one", len(calls))
		}
		for key, value := range want {
			if got := calls[0].Get(key); len(got) != 1 || got[0] != value {
				t.Errorf("server received metadata %s = %q, want exactly %q", key, got, value)
			}
		}
	}

	// Every read option arrives at the server in its own header.
	readOpts := []transport.ReadOption{
		transport.WithConsistency(transport.ConsistencyLinearizable),
		transport.WithReadTimeout(100),
		transport.WithAllowStale(),
	}
	got, err := tr.Get(context.Background(), "k", readOpts...)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("Get = %q, want v", got)
	}
	wantMetadata(kvSvc.gets, map[string]string{
		"x-qrdb-consistency":  transport.ConsistencyLinearizable.String(),
		"x-qrdb-read-timeout": "100",
		"x-qrdb-allow-stale":  "true",
	})

	// The write mode arrives in its header, and the write reaches the store.
	mode := transport.WithWriteMode(transport.WriteModeBatched)
	if err := tr.Put(context.Background(), "k", []byte("v2"), mode); err != nil {
		t.Fatalf("Put: %v", err)
	}
	wantMetadata(kvSvc.puts, map[string]string{
		"x-qrdb-write-mode": transport.WriteModeBatched.String(),
	})
	if string(kvSvc.Store["k"]) != "v2" {
		t.Fatalf("stored value = %q, want v2", kvSvc.Store["k"])
	}
}
