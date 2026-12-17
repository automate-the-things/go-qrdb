// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// homeCatalog is the database catalog of an isolated tenant whose catalog
// lives in its home store: until the home store is up, every listing fails
// as the real catalog does, with *TenantHomeUnavailableError.
type homeCatalog struct {
	up    atomic.Bool
	cause error
}

func (c *homeCatalog) TenantDatabases(_ context.Context, tenantID string) ([]string, error) {
	if !c.up.Load() {
		return nil, &TenantHomeUnavailableError{TenantID: tenantID, Err: c.cause}
	}
	return nil, nil
}

// homeProvisioningBinder fails the way a create's home-store provisioning
// does while the cluster has not activated cluster-shard-ids: the home
// group's shard-ID claim is refused. Once the feature is active it brings the
// home store up.
func homeProvisioningBinder(active *atomic.Bool, catalog *homeCatalog) CreateTenantOption {
	return WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
		if !active.Load() {
			return catalog.cause
		}
		catalog.up.Store(true)
		return nil
	}))
}

// TestCreateTenant_HomeRefusedForAnInactiveFeatureLeavesNothing (#2624): a
// create whose home store is refused because a cluster feature is not active
// yet is undone even though the undo cannot list the databases of a home store
// that never came up. No record is left, the refusal keeps its typed
// featuregate cause, and the same name is created once the feature is active.
func TestCreateTenant_HomeRefusedForAnInactiveFeatureLeavesNothing(t *testing.T) {
	fixtures := map[string]func(t *testing.T, catalog DatabaseLister) TenantServicer{
		"seal": func(t *testing.T, catalog DatabaseLister) TenantServicer {
			svc := undoneService(t, seal.NewMemoryBackend(), "node-a")
			WithUndoCleanupRoster(rosterOf("node-a"))(svc)
			WithDatabaseLister(catalog)(svc)
			return svc
		},
		"kv": func(t *testing.T, catalog DatabaseLister) TenantServicer {
			svc := undoneKVService(t, kvstore.NewMemoryKVStore(), "node-a", rosterOf("node-a"))
			svc.(TeardownWiring).SetDatabaseLister(catalog)
			return svc
		},
	}
	for name, build := range fixtures {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			catalog := &homeCatalog{cause: &feature.NotActiveError{Feature: "cluster-shard-ids"}}
			svc := build(t, catalog)
			var active atomic.Bool

			_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, homeProvisioningBinder(&active, catalog))
			var bindErr *FirstAdminBindError
			require.True(t, errors.As(err, &bindErr), "CreateTenant = %v, want *FirstAdminBindError", err)
			assert.NoError(t, bindErr.UndoErr, "the undo depended on the home store it was undoing")
			var inactive *feature.NotActiveError
			assert.True(t, errors.As(err, &inactive), "the refusal lost its featuregate cause: %v", err)

			_, err = svc.GetTenant(ctx, "acme")
			assert.ErrorIs(t, err, ErrTenantNotFound, "the refused create left its tenant record")

			active.Store(true)
			info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, homeProvisioningBinder(&active, catalog))
			require.NoError(t, err, "a second create of the name once the feature is active")
			assert.Equal(t, StatusActive, info.Status)
		})
	}
}

// An undo still refuses a tenant whose catalog cannot be read for another
// reason, and a deletion still refuses an unreadable catalog: only the undo
// of a create that never activated, whose home store is what is missing, may
// go on without the listing.
func TestDeleteTenant_UnreadableCatalogStillRefuses(t *testing.T) {
	ctx := context.Background()
	t.Run("delete of an active tenant", func(t *testing.T) {
		catalog := &homeCatalog{cause: errors.New("home group has no leader")}
		svc := undoneService(t, seal.NewMemoryBackend(), "node-a")
		WithUndoCleanupRoster(rosterOf("node-a"))(svc)
		WithDatabaseLister(catalog)(svc)
		catalog.up.Store(true)
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
		require.NoError(t, err)
		catalog.up.Store(false)

		err = svc.DeleteTenant(ctx, "acme")
		var listErr *DatabaseListError
		assert.True(t, errors.As(err, &listErr), "DeleteTenant = %v, want *DatabaseListError", err)
		_, err = svc.GetTenant(ctx, "acme")
		assert.NoError(t, err)
	})
	t.Run("undo with another listing failure", func(t *testing.T) {
		boom := errors.New("catalog read failed")
		svc := undoneService(t, seal.NewMemoryBackend(), "node-a")
		WithUndoCleanupRoster(rosterOf("node-a"))(svc)
		WithDatabaseLister(listerFunc(func(context.Context, string) ([]string, error) { return nil, boom }))(svc)
		binder := WithFirstAdmin(FirstAdminBinderFunc(func(context.Context, *TenantInfo) error {
			return errors.New("bind failed")
		}))
		_, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, binder)
		var bindErr *FirstAdminBindError
		require.True(t, errors.As(err, &bindErr), "CreateTenant = %v", err)
		assert.ErrorIs(t, bindErr.UndoErr, boom)
	})
}

// listerFunc adapts a function to DatabaseLister.
type listerFunc func(ctx context.Context, tenantID string) ([]string, error)

func (f listerFunc) TenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	return f(ctx, tenantID)
}
