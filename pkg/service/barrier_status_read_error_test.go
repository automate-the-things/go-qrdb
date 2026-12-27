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

package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var errMetadataRead = errors.New("service test: injected barrier metadata read failure")

// unreadableMetadata fails every read of a barrier's metadata record.
type unreadableMetadata struct{ seal.StorageBackend }

func (b unreadableMetadata) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "root-key.meta") {
		return nil, errMetadataRead
	}
	return b.StorageBackend.Get(ctx, key)
}

// restartedBarrier returns a new barrier over store, which an initialized one
// left behind.
func restartedBarrier(t *testing.T, store seal.StorageBackend) *seal.StorageBarrier {
	t.Helper()
	b, err := seal.NewStorageBarrier(testLogger(), store, seal.BarrierConfig{RootKeyPath: "root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// TestBarrierService_BarrierStatus_AfterARestart: a status whose metadata
// cannot be read is the read's error, never an uninitialized barrier, and a
// barrier that kept no metadata is initialized.
func TestBarrierService_BarrierStatus_AfterARestart(t *testing.T) {
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	if err := restartedBarrier(t, store).Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	info, err := NewBarrierService(restartedBarrier(t, unreadableMetadata{store})).BarrierStatus(ctx)
	if !errors.Is(err, errMetadataRead) || info != nil {
		t.Fatalf("BarrierStatus = (%+v, %v), want no status and the read's error", info, err)
	}

	if err := store.Delete(ctx, "root-key.meta"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	info, err = NewBarrierService(restartedBarrier(t, store)).BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus without metadata: %v", err)
	}
	if !info.Sealed || !info.Initialized || !info.InitializedAt.IsZero() {
		t.Fatalf("BarrierStatus without metadata = %+v, want sealed, initialized, no time", *info)
	}
}

// TestSealDatabase_UnreadableStatusStillSeals: a database whose barrier status
// cannot be read answers that error to a status, and is sealed all the same. A
// database with no barrier is refused and no record is written.
func TestSealDatabase_UnreadableStatusStillSeals(t *testing.T) {
	sealer := clustersealtest.New(true)
	svc, _ := newClusterDatabase(t, sealer, "secure")
	if err := svc.barrierMgr.RemoveBarrier("secure", tenantid.System); err != nil {
		t.Fatalf("RemoveBarrier: %v", err)
	}

	if err := svc.SealDatabase(opsCtx(), "secure"); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("SealDatabase without a barrier = %v, want seal.ErrTenantNotFound", err)
	}
	if got := sealer.Seals(); len(got) != 0 {
		t.Fatalf("seals = %v, want none for a database with no barrier", got)
	}

	cfg := &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if err := svc.barrierMgr.RegisterBarrier("secure", tenantid.System, cfg, unreadableMetadata{seal.NewMemoryBackend()}); err != nil {
		t.Fatalf("RegisterBarrier: %v", err)
	}
	if st, err := svc.DatabaseBarrierStatus(opsCtx(), "secure"); !errors.Is(err, errMetadataRead) {
		t.Fatalf("DatabaseBarrierStatus = (%+v, %v), want the read's error", st, err)
	}
	if err := svc.SealDatabase(opsCtx(), "secure"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}
	want := clusterseal.DatabaseBarrier(tenantid.System, "secure")
	if got := sealer.Seals(); len(got) != 1 || got[0] != want {
		t.Fatalf("seals = %v, want %v", got, want)
	}
}
