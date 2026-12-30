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

package unix

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	sdkunix "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

// TestUnix_FollowerReadMetadata_ReachesKVService proves a follower read the
// SDK Unix-socket transport sends reaches the KV service as FollowerRead
// (#2096): the SDK names it in the x-qrdb-consistency metadata and encodes it
// as EVENTUAL in the body, and the Unix server shares the gRPC service.
func TestUnix_FollowerReadMetadata_ReachesKVService(t *testing.T) {
	kv := newMockKVService()
	kv.store["k"] = []byte("v")
	var (
		mu  sync.Mutex
		got []consistency.ReadOptions
	)
	kv.onGetWithConsistency = func(opts consistency.ReadOptions) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, opts)
	}

	socketPath := tempSocketPath(t)
	serverTLS := selfSignedTLSConfig(t)
	srv := NewServer(kv, &mockAdminService{}, socketPath, WithTLS(serverTLS))
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer srv.Stop()

	tr, err := sdkunix.New(transport.WithAddress(socketPath), transport.WithTLSConfig(&tls.Config{
		RootCAs:    serverTLS.RootCAs,
		ServerName: "localhost",
		MinVersion: tls.VersionTLS13,
	}))
	if err != nil {
		t.Fatalf("sdk New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("sdk Connect: %v", err)
	}
	defer func() { _ = tr.Close() }()

	val, err := tr.Get(context.Background(), "k", transport.WithConsistency(transport.ConsistencyFollower))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(val) != "v" {
		t.Fatalf("Get = %q, want %q", val, "v")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("GetWithConsistency calls = %d, want 1", len(got))
	}
	if got[0].Consistency != consistency.FollowerRead {
		t.Fatalf("KV service read consistency = %v, want %v", got[0].Consistency, consistency.FollowerRead)
	}
}
