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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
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

// TestBarrierEnableEncryption_MigratorRefusalIsUnimplemented pins that a
// WIRED migrator declining the migration answers Unimplemented, as an unwired
// one does, rather than Internal. Unix serves this same gRPC service.
func TestBarrierEnableEncryption_MigratorRefusalIsUnimplemented(t *testing.T) {
	mig := &captureGRPCMigrator{ch: make(chan grpcMigrateCall, 1), err: &migrationRefusalError{reason: "no seal store"}}
	client, cleanup := startSQLTestServer(t, WithEncryptionMigrator(mig))
	defer cleanup()

	_, err := client.BarrierEnableEncryption(context.Background(), &pb.BarrierEnableEncryptionRequest{
		Strategy: "passphrase", Passphrase: []byte("pw"),
	})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("code = %v, want Unimplemented (err=%v)", status.Code(err), err)
	}
	if got := ServiceErrorCode(&migrationRefusalError{reason: "x"}); got != codes.Unimplemented {
		t.Fatalf("ServiceErrorCode = %v, want Unimplemented", got)
	}
}

// TestBarrierEnableEncryption_DataPlaneRecyclingIsUnavailable pins the
// retryable answer for a migration that arrives mid-recycle.
func TestBarrierEnableEncryption_DataPlaneRecyclingIsUnavailable(t *testing.T) {
	mig := &captureGRPCMigrator{ch: make(chan grpcMigrateCall, 1), err: &service.DataPlaneRecyclingError{Service: "tenant"}}
	client, cleanup := startSQLTestServer(t, WithEncryptionMigrator(mig))
	defer cleanup()

	_, err := client.BarrierEnableEncryption(context.Background(), &pb.BarrierEnableEncryptionRequest{
		TenantId: "acme", Strategy: "passphrase", Passphrase: []byte("pw"),
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
}

// TestBarrierEnableEncryption_NodeClosedIsUnavailable pins that a migration
// refused because the node is closing is retryable, not Internal.
func TestBarrierEnableEncryption_NodeClosedIsUnavailable(t *testing.T) {
	mig := &captureGRPCMigrator{ch: make(chan grpcMigrateCall, 1), err: service.ErrNodeClosed}
	client, cleanup := startSQLTestServer(t, WithEncryptionMigrator(mig))
	defer cleanup()

	_, err := client.BarrierEnableEncryption(context.Background(), &pb.BarrierEnableEncryptionRequest{
		Strategy: "passphrase", Passphrase: []byte("pw"),
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if got := ServiceErrorCode(service.ErrNodeClosed); got != codes.Unavailable {
		t.Fatalf("ServiceErrorCode = %v, want Unavailable", got)
	}
}
