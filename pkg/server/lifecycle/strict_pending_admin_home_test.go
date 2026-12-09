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
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
)

// The pending first admin and SO of a strict tenant name its accounts: on a
// standalone node (LocalHomes) BuildServices keeps them in the tenant's own
// home store, never on platform storage, and the admin is activated from
// there. Ruling 362/363: a strict tenant's data is never read from outside.

func TestPendingAdmins_StrictTenantKeptInHomeNotPlatform(t *testing.T) {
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
			if err := s.routed.Create(ctx, onbStrictTenant, &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: "tp-" + name}); err != nil {
				t.Fatalf("Create: %v", err)
			}
			if got, err := s.platform.Get(ctx, onbStrictTenant); err != nil || got != nil {
				t.Fatalf("platform storage holds the strict tenant's pending %s (%+v, err=%v)", name, got, err)
			}
			if got, err := s.inHome(t).Get(ctx, onbStrictTenant); err != nil || got == nil || got.Username != onbAdminUsername {
				t.Fatalf("home store's pending %s = %+v, err=%v; want %q", name, got, err, onbAdminUsername)
			}
			got, err := s.routed.Get(ctx, onbStrictTenant)
			if err != nil || got == nil || got.Username != onbAdminUsername {
				t.Fatalf("routed Get = %+v, err=%v; want %q", got, err, onbAdminUsername)
			}
			if deleted, err := s.routed.Delete(ctx, onbStrictTenant, got); err != nil || !deleted {
				t.Fatalf("routed Delete = %v, %v; want true, nil", deleted, err)
			}
			if got, err := s.inHome(t).Get(ctx, onbStrictTenant); err != nil || got != nil {
				t.Fatalf("home store still holds the pending %s after Delete (%+v, err=%v)", name, got, err)
			}
		})
	}
}

func TestPendingAdmins_StrictTenantAdminActivatesFromHome(t *testing.T) {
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
	if got, err := tenantadmin.NewKVStore(strictHome(t, node)).Get(ctx, onbStrictTenant); err != nil || got != nil {
		t.Fatalf("home store still holds the activated admin's pending record (%+v, err=%v)", got, err)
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
func TestPendingAdmins_StrictTenantWithoutReadableHomeFailsClosed(t *testing.T) {
	node, _ := buildOnboardingAuditNode(t)
	ctx := context.Background()
	const sealed = "sealedco"
	if _, err := node.Tenant.CreateTenant(ctx, sealed, sealed, tenant.IsolationRaft,
		tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict)); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	for name, s := range map[string]tenantadmin.Store{"admin": node.PendingAdmins, "security officer": node.PendingSOs} {
		err := s.Create(ctx, sealed, &tenantadmin.Pending{Username: onbAdminUsername, Thumbprint: "tp"})
		var refused *lifecycle.StrictTenantPendingAccountError
		if !errors.As(err, &refused) || refused.TenantID != sealed || refused.Account != name {
			t.Fatalf("%s Create = %v; want *lifecycle.StrictTenantPendingAccountError for %s", name, err, sealed)
		}
		// The refusal reaches a transport inside the provisioning's own
		// wrapper; it is a failed precondition there, not the retryable
		// unavailable its sealed-store cause alone would classify as.
		if !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("%s Create = %v; want the sealed home as its cause", name, err)
		}
		if got := errclass.Classify(&bootstrap.PendingTenantAdminError{Op: "read", Cause: err}); got != errclass.FailedPrecondition {
			t.Fatalf("%s refusal classifies as %s; want %s", name, got, errclass.FailedPrecondition)
		}
		if want := "home store is sealed"; !strings.Contains(err.Error(), want) {
			t.Fatalf("%s refusal = %q; want it to say %q", name, err, want)
		}
	}
	platform := lifecycle.NewKVStoreAdapter(node.KV)
	for name, s := range map[string]tenantadmin.Store{"admin": tenantadmin.NewKVStore(platform), "so": tenantadmin.NewSOKVStore(platform)} {
		if got, err := s.Get(ctx, sealed); err != nil || got != nil {
			t.Fatalf("platform storage holds the refused pending %s (%+v, err=%v)", name, got, err)
		}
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
