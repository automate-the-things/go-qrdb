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
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/peer"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

// The migration runs on the request context without its cancellation
// (context.WithoutCancel), as on every transport: it outlives the request,
// and it carries the request's values -- the caller's identity and tenant.
// context.Background() would carry neither.
// Over gRPC the request's values include its peer, and the server cancels
// the request context once the response is sent.
func TestBarrierEnableEncryption_MigrationKeepsTheRequestValues(t *testing.T) {
	mig := &captureGRPCMigrator{ch: make(chan grpcMigrateCall, 1)}
	client, cleanup := startSQLTestServer(t, WithEncryptionMigrator(mig))
	defer cleanup()
	if _, err := client.BarrierEnableEncryption(context.Background(), &pb.BarrierEnableEncryptionRequest{
		Strategy: "passphrase", Mechanism: "swap", Passphrase: []byte("pw"),
	}); err != nil {
		t.Fatalf("BarrierEnableEncryption: %v", err)
	}
	select {
	case call := <-mig.ch:
		if _, ok := peer.FromContext(call.ctx); !ok {
			t.Fatal("the migration context lost the request's values (no peer)")
		}
		assert.Never(t, func() bool { return call.ctx.Err() != nil }, 50*time.Millisecond, time.Millisecond,
			"the migration context was cancelled with the request")
	case <-time.After(5 * time.Second):
		t.Fatal("migrator never invoked")
	}
}
