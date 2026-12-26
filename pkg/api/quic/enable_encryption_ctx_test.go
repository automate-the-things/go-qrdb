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

package quic

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

type migrationMarkerKey struct{}

// The migration runs on the request context without its cancellation
// (context.WithoutCancel), as on every transport: it outlives the request,
// and it carries the request's values -- the caller's identity and tenant.
// context.Background() would carry neither.
func TestHandleBarrierEnableEncryption_MigrationKeepsTheRequestValues(t *testing.T) {
	mig := &captureQUICMigrator{ch: make(chan quicMigrateCall, 1)}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithEncryptionMigrator(mig))
	payload, _ := proto.Marshal(&pb.BarrierEnableEncryptionRequest{Strategy: "passphrase", Mechanism: "swap", Passphrase: []byte("pw")})

	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), migrationMarkerKey{}, "request"))
	if _, err := srv.handleBarrierEnableEncryption(ctx, payload); err != nil {
		t.Fatalf("handleBarrierEnableEncryption: %v", err)
	}
	cancel()
	select {
	case call := <-mig.ch:
		if call.ctx.Value(migrationMarkerKey{}) != "request" {
			t.Fatal("the migration context lost the request's values")
		}
		if call.ctx.Err() != nil {
			t.Fatalf("the migration context was cancelled with the request: %v", call.ctx.Err())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("migrator never invoked")
	}
}
