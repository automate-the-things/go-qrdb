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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
)

// TestRecordedTenantIDs_NamesATenantWhoseRecordIsUnreadable: ListTenants
// leaves such a tenant out, so a backup that trusted it would too.
func TestRecordedTenantIDs_NamesATenantWhoseRecordIsUnreadable(t *testing.T) {
	ctx := context.Background()
	kvStore := newMemKVStore()
	kvSvc, err := NewKVTenantService(kvStore, slog.Default())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	svc, _, sealStore := newReconcileService(t)
	for _, tc := range []struct {
		name string
		put  func(context.Context, string, []byte) error
		svc  any
	}{
		{"kv", kvStore.Put, kvSvc},
		{"seal", sealStore.Put, svc},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for id, record := range map[string]string{"good": `{"id":"good"}`, "torn": `{"id":"to`} {
				if err := tc.put(ctx, metadataPrefix+id, []byte(record)); err != nil {
					t.Fatalf("Put %s: %v", id, err)
				}
			}
			ids, err := tc.svc.(interface {
				RecordedTenantIDs(context.Context) ([]string, error)
			}).RecordedTenantIDs(ctx)
			slices.Sort(ids)
			if err != nil || !slices.Equal(ids, []string{"good", "torn"}) {
				t.Fatalf("RecordedTenantIDs = %q, %v; want good and torn", ids, err)
			}
		})
	}
}

func TestRecordedTenantIDs_UnreadableCatalogFails(t *testing.T) {
	boom := errors.New("store down")
	_, err := recordedTenantIDs(context.Background(), func(context.Context, string) ([]string, error) { return nil, boom })
	var failed *StoreError
	if !errors.As(err, &failed) || !errors.Is(err, boom) {
		t.Fatalf("recordedTenantIDs = %v; want *StoreError over %v", err, boom)
	}
}
