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

package group

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

var errTombstoneRead = errors.New("injected tombstone read fault")

// tombstoneFaultStore fails every read of a tenant's deletion record while
// fail is set.
type tombstoneFaultStore struct {
	*kvstoretest.GuardedMemoryStore
	fail bool
}

func (s *tombstoneFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.fail && strings.HasPrefix(key, tenant.TombstonePrefix) {
		return nil, errTombstoneRead
	}
	return s.GuardedMemoryStore.Get(ctx, key)
}

// contents returns every record of the store.
func (s *tombstoneFaultStore) contents(t *testing.T) map[string]string {
	t.Helper()
	keys, err := s.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	out := make(map[string]string, len(keys))
	for _, key := range keys {
		value, err := s.GuardedMemoryStore.Get(context.Background(), key)
		if err != nil {
			t.Fatalf("Get(%s): %v", key, err)
		}
		out[key] = string(value)
	}
	return out
}

// newRoutedOverTenants returns a routed service over the real tenant service
// and store resolver, with the prefix tenants acme and globex.
func newRoutedOverTenants(t *testing.T) (*tombstoneFaultStore, GroupServicer) {
	t.Helper()
	shared := &tombstoneFaultStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	tenants, err := tenant.NewKVTenantService(shared, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	for _, id := range []string{"acme", "globex"} {
		if _, err := tenants.CreateTenant(context.Background(), id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
			t.Fatalf("CreateTenant(%s): %v", id, err)
		}
	}
	resolver, err := tenant.NewStoreResolver(shared, nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	svc, err := NewRoutingService(resolver, WithMemberRevoker(&recordingRevoker{}))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	return shared, svc
}

func createIn(svc GroupServicer, tenantID string) error {
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	_, err := svc.CreateGroup(ctx, &CreateGroupRequest{TenantID: tenantID, Name: "keepers"})
	return err
}

// A tenant whose deletion record is written gets no group, though the tenant's
// own record is still there, and nothing is stored. Another tenant is not
// affected.
func TestRouted_CreateGroup_RefusesATenantWithADeletionRecord(t *testing.T) {
	shared, svc := newRoutedOverTenants(t)
	if err := shared.Put(context.Background(), tenant.TombstonePrefix+"acme", []byte("{}")); err != nil {
		t.Fatalf("Put tombstone: %v", err)
	}
	if _, err := shared.Get(context.Background(), tenant.MetadataKey("acme")); err != nil {
		t.Fatalf("the tenant's own record must still be there: %v", err)
	}
	before := shared.contents(t)

	err := createIn(svc, "acme")
	var deleted *tenant.TenantDeletedError
	if !errors.As(err, &deleted) || deleted.TenantID != "acme" {
		t.Fatalf("CreateGroup = %v (%T), want *tenant.TenantDeletedError for acme", err, err)
	}
	if after := shared.contents(t); !maps.Equal(before, after) {
		t.Fatalf("the refused create changed the store: %d records before, %d after", len(before), len(after))
	}
	if err := createIn(svc, "globex"); err != nil {
		t.Fatalf("CreateGroup in globex: %v", err)
	}
}

// A deletion record that cannot be read fails the create with the read's
// error, and nothing is stored.
func TestRouted_CreateGroup_FailsWhenTheDeletionRecordCannotBeRead(t *testing.T) {
	shared, svc := newRoutedOverTenants(t)
	before := shared.contents(t)

	shared.fail = true
	if err := createIn(svc, "acme"); !errors.Is(err, errTombstoneRead) {
		t.Fatalf("CreateGroup = %v, want the read fault", err)
	}
	if after := shared.contents(t); !maps.Equal(before, after) {
		t.Fatalf("the failed create changed the store: %d records before, %d after", len(before), len(after))
	}

	shared.fail = false
	if err := createIn(svc, "acme"); err != nil {
		t.Fatalf("CreateGroup once the record can be read: %v", err)
	}
}
