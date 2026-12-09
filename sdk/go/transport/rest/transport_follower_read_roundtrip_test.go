// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
