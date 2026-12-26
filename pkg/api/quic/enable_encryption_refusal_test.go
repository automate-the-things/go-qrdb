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

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// migrationRefusalError stands in for a migrator's own typed refusal -- the shape
// sdk/go/node's MigrationNotSupportedError has -- which is NOT the sentinel
// itself but reports as it through errors.Is. A mapping that compared with ==
// instead of errors.Is would miss it.
type migrationRefusalError struct{ reason string }

func (e *migrationRefusalError) Error() string { return "migration not supported: " + e.reason }

func (e *migrationRefusalError) Is(target error) bool {
	return target == service.ErrMigrationProviderUnavailable
}

// TestHandleBarrierEnableEncryption_MigratorRefusalIsUnimplemented pins that a
// WIRED migrator declining the migration reaches the client as
// StatusUnimplemented -- what ServiceNotConfiguredError already gives an
// unwired one -- and not the generic StatusError.
func TestHandleBarrierEnableEncryption_MigratorRefusalIsUnimplemented(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "the shared sentinel", err: service.ErrMigrationProviderUnavailable},
		{name: "a typed refusal matching it", err: &migrationRefusalError{reason: "no seal store"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mig := &captureQUICMigrator{ch: make(chan quicMigrateCall, 1), err: tt.err}
			srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithEncryptionMigrator(mig))
			payload, _ := proto.Marshal(&pb.BarrierEnableEncryptionRequest{Strategy: "passphrase", Passphrase: []byte("pw")})

			_, err := srv.handleBarrierEnableEncryption(context.Background(), payload)
			if err == nil {
				t.Fatal("expected the migrator's refusal")
			}
			if status, _ := mapServiceError(err); status != wire.StatusUnimplemented {
				t.Fatalf("status = %s, want UNIMPLEMENTED", wire.StatusName(status))
			}
		})
	}
}

// TestHandleBarrierEnableEncryption_DataPlaneRecyclingIsUnavailable pins the
// retryable answer for a migration that arrives mid-recycle.
func TestHandleBarrierEnableEncryption_DataPlaneRecyclingIsUnavailable(t *testing.T) {
	mig := &captureQUICMigrator{ch: make(chan quicMigrateCall, 1), err: &service.DataPlaneRecyclingError{Service: "tenant"}}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithEncryptionMigrator(mig))
	payload, _ := proto.Marshal(&pb.BarrierEnableEncryptionRequest{TenantId: "acme", Strategy: "passphrase", Passphrase: []byte("pw")})

	_, err := srv.handleBarrierEnableEncryption(context.Background(), payload)
	if status, _ := mapServiceError(err); status != wire.StatusUnavailable {
		t.Fatalf("status = %s, want UNAVAILABLE", wire.StatusName(status))
	}
}

// TestHandleBarrierEnableEncryption_NodeClosedIsUnavailable pins that a
// migration refused because the node is closing is retryable.
func TestHandleBarrierEnableEncryption_NodeClosedIsUnavailable(t *testing.T) {
	mig := &captureQUICMigrator{ch: make(chan quicMigrateCall, 1), err: service.ErrNodeClosed}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithEncryptionMigrator(mig))
	payload, _ := proto.Marshal(&pb.BarrierEnableEncryptionRequest{Strategy: "passphrase", Passphrase: []byte("pw")})

	_, err := srv.handleBarrierEnableEncryption(context.Background(), payload)
	if status, _ := mapServiceError(err); status != wire.StatusUnavailable {
		t.Fatalf("status = %s, want UNAVAILABLE", wire.StatusName(status))
	}
}
