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

package embedded

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// barrierWithUnreadableMetadata is the barrier service of a restarted node:
// a new barrier over an initialized one's store, whose initialization
// metadata does not parse.
func barrierWithUnreadableMetadata(t *testing.T) service.BarrierServicer {
	t.Helper()
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	open := func() *seal.StorageBarrier {
		b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), store,
			seal.BarrierConfig{RootKeyPath: "root-key"}, seal.NewNoneStrategy())
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		return b
	}
	if err := open().Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := store.Put(ctx, "root-key.meta", []byte("not-json")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	return service.NewBarrierService(open())
}

// TestBarrierStatus_UnreadableMetadataIsAnError: a status that cannot be read
// is an error, not an uninitialized barrier.
func TestBarrierStatus_UnreadableMetadataIsAnError(t *testing.T) {
	tr, err := New(newMockKVService(), &mockAdminService{}, WithBarrierService(barrierWithUnreadableMetadata(t)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := tr.BarrierStatus(context.Background())
	var syntax *json.SyntaxError
	if !errors.As(err, &syntax) {
		t.Fatalf("BarrierStatus = (%v, %v), want the metadata's parse error", got, err)
	}
	if got != nil {
		t.Fatalf("status = %+v, want none beside the error", got)
	}
}
