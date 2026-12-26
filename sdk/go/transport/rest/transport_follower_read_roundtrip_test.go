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

package rest

import (
	"context"
	"testing"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRESTRoundTrip_FollowerRead_AcceptedByServer performs a follower read
// through the Go SDK REST transport against the real REST server handler
// over a standalone backend. The server parses the consistency query
// parameter with pkg/consistency, so the SDK's spelling of the level must
// be one the server accepts: a mismatched spelling is refused with 400.
func TestRESTRoundTrip_FollowerRead_AcceptedByServer(t *testing.T) {
	kv := service.NewBackendKVService(database.NewStandaloneBackend(memory.NewStorage()))
	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(kv, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	c := newRoundTripClient(t, "https://"+srv.Addr(), roots)
	ctx := context.Background()

	if err := c.Put(ctx, "follower-read-key", []byte("v1")); err != nil {
		t.Fatalf("Put: %v", err)
	}

	got, err := c.Get(ctx, "follower-read-key", transport.WithConsistency(transport.ConsistencyFollower))
	if err != nil {
		t.Fatalf("Get with ConsistencyFollower: %v", err)
	}
	if string(got) != "v1" {
		t.Fatalf("Get with ConsistencyFollower = %q, want %q", got, "v1")
	}

	keys, err := c.List(ctx, "follower-read-", transport.WithConsistency(transport.ConsistencyFollower))
	if err != nil {
		t.Fatalf("List with ConsistencyFollower: %v", err)
	}
	if len(keys) != 1 || keys[0] != "follower-read-key" {
		t.Fatalf("List with ConsistencyFollower = %v, want [follower-read-key]", keys)
	}
}
