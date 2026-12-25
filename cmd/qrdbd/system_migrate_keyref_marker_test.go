// Copyright (c) 2026 Jeremy Hahn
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

package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recodeKeyRefMarkerKey is a tenant barrier key-reference marker's key in
// the system barrier (pkg/tenant's barrierKeyRefMarkerPrefix + tenant ID).
const recodeKeyRefMarkerKey = "__sys:tenants-barrier-key-ref/acme"

// TestRecodeSystemBarrier_MigratesKeyRefMarkers: enable-encryption
// re-encrypts the tenant barrier key-reference markers with the seal store:
// the keyed barrier reads a marker written before the recode, and no staged
// copy is left behind.
func TestRecodeSystemBarrier_MigratesKeyRefMarkers(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := newRecodeSourceBarrierOn(t, backend)
	marker := []byte(`{"strategy_id":"test-kms","key_ref":"kms://owner-key"}`)
	if err := source.Put(ctx, recodeKeyRefMarkerKey, marker); err != nil {
		t.Fatalf("Put marker: %v", err)
	}
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}

	staged, err := backend.List(ctx, "__sys:tenants-barrier-key-ref.migrating/")
	if err != nil {
		t.Fatalf("List staged: %v", err)
	}
	if len(staged) != 0 {
		t.Fatalf("staged markers left behind: %v", staged)
	}
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("daemon-migrate-pw"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	keyed, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = keyed.Close() })
	if err := keyed.Unseal(ctx, seal.MustCredentials(ctx, []byte("daemon-migrate-pw"))); err != nil {
		t.Fatalf("Unseal keyed barrier: %v", err)
	}
	got, err := keyed.Get(ctx, recodeKeyRefMarkerKey)
	if err != nil {
		t.Fatalf("keyed Get marker: %v", err)
	}
	if !bytes.Equal(got, marker) {
		t.Fatalf("marker = %q, want %q", got, marker)
	}
}
