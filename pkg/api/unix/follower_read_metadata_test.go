// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
