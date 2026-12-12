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

package lifecycle_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// The pending first admin and SO of a strict tenant name its accounts: on a
// standalone node (LocalHomes) BuildServices keeps them in the tenant's own
// home store, never on platform storage, and the admin is activated from
// there. Ruling 362/363: a strict tenant's data is never read from outside.

func TestPendingAdmins_StrictTenantKeptOnPlatformNotHome(t *testing.T) {
	node, _ := buildOnboardingAuditNode(t)
	ctx := context.Background()
	stores := map[string]struct {
		routed   tenantadmin.Store
		platform tenantadmin.Store
		inHome   func(*testing.T) tenantadmin.Store
	}{
		"admin": {node.PendingAdmins, tenantadmin.NewKVStore(lifecycle.NewKVStoreAdapter(node.KV)), func(t *testing.T) tenantadmin.Store {
			return tenantadmin.NewKVStore(strictHome(t, node))
		}},
		"so": {node.PendingSOs, tenantadmin.NewSOKVStore(lifecycle.NewKVStoreAdapter(node.KV)), func(t *testing.T) tenantadmin.Store {
			return tenantadmin.NewSOKVStore(strictHome(t, node))
		}},
	}
	for name, s := range stores {
		t.Run(name, func(t *testing.T) {
			full := &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: "tp-" + name, NotAfter: time.Now().Add(time.Hour).UTC(), Serial: "0a"}
			if err := s.routed.Create(ctx, onbStrictTenant, full); err != nil {
				t.Fatalf("Create: %v", err)
			}
			got, err := s.platform.Get(ctx, onbStrictTenant)
			if err != nil || got == nil || got.Username != onbAdminUsername || got.Thumbprint != "tp-"+name || !got.NotAfter.IsZero() || got.Serial != "" {
				t.Fatalf("platform pending %s = %+v, err=%v; want username and fingerprint only", name, got, err)
			}
			if got, err := s.inHome(t).Get(ctx, onbStrictTenant); err != nil || got != nil {
				t.Fatalf("home store holds the pending %s (%+v, err=%v)", name, got, err)
			}
			read, err := s.routed.Get(ctx, onbStrictTenant)
			if err != nil || read == nil || read.Username != onbAdminUsername {
				t.Fatalf("routed Get = %+v, err=%v; want %q", read, err, onbAdminUsername)
			}
			if deleted, err := s.routed.Delete(ctx, onbStrictTenant, read); err != nil || !deleted {
				t.Fatalf("routed Delete = %v, %v; want true, nil", deleted, err)
			}
			if got, err := s.platform.Get(ctx, onbStrictTenant); err != nil || got != nil {
				t.Fatalf("platform store still holds the pending %s after Delete (%+v, err=%v)", name, got, err)
			}
		})
	}
}

func TestPendingAdmins_StrictTenantAdminActivatesFromPlatformRecord(t *testing.T) {
	node, _ := buildOnboardingAuditNode(t)
	ctx := context.Background()
	if err := node.PendingAdmins.Create(ctx, onbStrictTenant, &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: spkiThumbprint(t)}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	done, err := bootstrap.CompletePendingTenantAdminOnce(ctx, onbStrictTenant, bootstrap.Dependencies{
		Users: node.User, Roles: node.Role, PendingAdmins: node.PendingAdmins,
		Logger: slog.New(slog.DiscardHandler),
	}, bootstrap.AdminCompletionBounds{})
	if err != nil || !done {
		t.Fatalf("CompletePendingTenantAdminOnce = %v, %v; want true, nil", done, err)
	}
	if _, err := node.User.GetUserByUsername(tenant.WithTenantID(ctx, onbStrictTenant), onbStrictTenant, onbAdminUsername); err != nil {
		t.Fatalf("the strict tenant's admin is not active: %v", err)
	}
	if got, err := tenantadmin.NewKVStore(lifecycle.NewKVStoreAdapter(node.KV)).Get(ctx, onbStrictTenant); err != nil || got != nil {
		t.Fatalf("platform store still holds the activated admin's pending record (%+v, err=%v)", got, err)
	}
}

func TestPendingAdmins_InheritTenantStaysOnPlatform(t *testing.T) {
	node, _ := buildOnboardingAuditNode(t)
	ctx := context.Background()
	if err := node.PendingAdmins.Create(ctx, onbInheritTenant, &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: "tp"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	platform := tenantadmin.NewKVStore(lifecycle.NewKVStoreAdapter(node.KV))
	if got, err := platform.Get(ctx, onbInheritTenant); err != nil || got == nil || got.Username != onbAdminUsername {
		t.Fatalf("platform pending admin of a non-strict tenant = %+v, err=%v; want %q", got, err, onbAdminUsername)
	}
}

// A strict tenant whose home is not readable at onboarding (its self-managed
// barrier is not initialized) is refused, named, and nothing is written to
// platform storage. Whether onboarding should refuse there is an owner
// question; the store only never falls back to platform storage.
func TestPendingAdmins_StrictTenantSealedHomeWaitsOnPlatform(t *testing.T) {
	// Ruling 1888, QR-1a (c): a strict tenant whose home is sealed at create
	// keeps its first admin (and SO) on the platform store as username and
	// public-key fingerprint only; the completion that runs at the admin's
	// encryption setup binds the account and deletes the platform record.
	// Nothing pending is ever written to the home.
	node, _, registry := buildOnboardingAuditNodeWithRegistry(t)
	ctx := context.Background()
	const sealed = "sealedco"
	if _, err := node.Tenant.CreateTenant(ctx, sealed, sealed, tenant.IsolationRaft,
		tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict), tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	tp := spkiThumbprint(t)
	platform := lifecycle.NewKVStoreAdapter(node.KV)
	stores := map[string]struct {
		routed, platform, home func(kvstore.KVStore) tenantadmin.Store
	}{
		"admin": {
			routed:   func(kvstore.KVStore) tenantadmin.Store { return node.PendingAdmins },
			platform: func(kvstore.KVStore) tenantadmin.Store { return tenantadmin.NewKVStore(platform) },
			home:     func(h kvstore.KVStore) tenantadmin.Store { return tenantadmin.NewKVStore(h) },
		},
		"security officer": {
			routed:   func(kvstore.KVStore) tenantadmin.Store { return node.PendingSOs },
			platform: func(kvstore.KVStore) tenantadmin.Store { return tenantadmin.NewSOKVStore(platform) },
			home:     func(h kvstore.KVStore) tenantadmin.Store { return tenantadmin.NewSOKVStore(h) },
		},
	}
	for name, s := range stores {
		full := &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: tp, NotAfter: time.Now().Add(time.Hour).UTC(), Serial: "0a1b"}
		if err := s.routed(nil).Create(ctx, sealed, full); err != nil {
			t.Fatalf("%s Create with the home sealed = %v; want the account waiting on platform storage", name, err)
		}
		got, err := s.platform(nil).Get(ctx, sealed)
		if err != nil || got == nil {
			t.Fatalf("platform %s record = %+v, %v; want the waiting record", name, got, err)
		}
		encoded, err := json.Marshal(got)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(fields) != 2 || fields["username"] != onbAdminUsername || fields["thumbprint"] != tp {
			t.Fatalf("platform %s record = %s; want the username and fingerprint only", name, encoded)
		}
		// The first-init window reads it through the routed store.
		if read, err := s.routed(nil).Get(ctx, sealed); err != nil || read == nil || read.Thumbprint != tp {
			t.Fatalf("%s Get with the home sealed = %+v, %v; want the waiting record", name, read, err)
		}
	}
	// The home stays locked: nothing reads or writes it before the setup.
	if _, err := node.StoreResolver.Resolve(ctx, sealed); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Resolve sealed home = %v; want tenant.ErrTenantSealed", err)
	}

	// The admin sets up the tenant's encryption; the barrier-ready
	// completion creates the account from the platform record.
	if err := registry.InitializeTenant(ctx, sealed, seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	home, err := node.StoreResolver.Resolve(ctx, sealed)
	if err != nil {
		t.Fatalf("Resolve home after setup: %v", err)
	}
	waiting, err := node.PendingSOs.Get(ctx, sealed)
	if err != nil || waiting == nil || waiting.Thumbprint != tp {
		t.Fatalf("SO Get after setup = %+v, %v; want the platform record", waiting, err)
	}
	if got, err := stores["security officer"].home(home).Get(ctx, sealed); err != nil || got != nil {
		t.Fatalf("home SO record after setup = %+v, %v; want none", got, err)
	}
	if deleted, err := node.PendingSOs.Delete(ctx, sealed, waiting); err != nil || !deleted {
		t.Fatalf("SO Delete after setup = %v, %v; want true, nil", deleted, err)
	}
	done, err := bootstrap.CompletePendingTenantAdminOnce(ctx, sealed, bootstrap.Dependencies{
		Users: node.User, Roles: node.Role, PendingAdmins: node.PendingAdmins,
		Logger: slog.New(slog.DiscardHandler),
	}, bootstrap.AdminCompletionBounds{})
	if err != nil || !done {
		t.Fatalf("CompletePendingTenantAdminOnce = %v, %v; want true, nil", done, err)
	}
	if _, err := node.User.GetUserByUsername(tenant.WithTenantID(ctx, sealed), sealed, onbAdminUsername); err != nil {
		t.Fatalf("the strict tenant's admin is not active: %v", err)
	}
	for name, s := range stores {
		if got, err := s.platform(nil).Get(ctx, sealed); err != nil || got != nil {
			t.Fatalf("platform storage still holds the %s record after setup (%+v, err=%v)", name, got, err)
		}
	}
	if got, err := stores["admin"].home(home).Get(ctx, sealed); err != nil || got != nil {
		t.Fatalf("home store still holds the activated admin's pending record (%+v, err=%v)", got, err)
	}
}

func strictHome(t *testing.T, node *lifecycle.Node) kvstore.KVStore {
	t.Helper()
	home, err := node.StoreResolver.Resolve(context.Background(), onbStrictTenant)
	if err != nil {
		t.Fatalf("Resolve home: %v", err)
	}
	return home
}
