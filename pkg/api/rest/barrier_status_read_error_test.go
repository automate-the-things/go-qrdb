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
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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
// is a 500 on the barrier's own route and on the first-run probe, and neither
// body says the barrier is not initialized.
func TestBarrierStatus_UnreadableMetadataIsAnError(t *testing.T) {
	srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0",
		WithBarrierService(barrierWithUnreadableMetadata(t)))
	for _, path := range []string{"/v1/barrier/status", "/v1/config/initialized"} {
		t.Run(path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			srv.dispatch(rec, httptest.NewRequest(http.MethodGet, path, nil))
			assertStatus(t, rec, http.StatusInternalServerError)
			var body map[string]any
			decodeJSON(t, rec, &body)
			if text, _ := body["error"].(string); strings.TrimSpace(text) == "" {
				t.Fatalf("body = %v, want an error", body)
			}
			if _, answered := body["initialized"]; answered {
				t.Fatalf("body = %v, want no initialized answer", body)
			}
		})
	}
}
