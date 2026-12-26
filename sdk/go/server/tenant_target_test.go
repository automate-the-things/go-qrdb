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

package server_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

// fakeTenantTargetAuthorizer is a canned sdkserver.TenantTargetAuthorizer, so a
// module written against the SDK alone can be exercised without a real
// *AuthMiddleware.
type fakeTenantTargetAuthorizer struct {
	gotTenantID string
	gotPerm     permission.Permission
	err         error
}

func (f *fakeTenantTargetAuthorizer) AuthorizeTenantTarget(_ context.Context, tenantID string, perm permission.Permission) error {
	f.gotTenantID = tenantID
	f.gotPerm = perm
	return f.err
}

// targetAwareModule is the module shape a composing host writes against the
// SDK alone: it stashes the authorizer the server hands it and uses it from
// a handler on whichever transport it registers.
type targetAwareModule struct {
	sdkserver.BaseModule
	authz sdkserver.TenantTargetAuthorizer
}

func (m *targetAwareModule) Name() string { return "target-aware" }

func (m *targetAwareModule) SetTenantTargetAuthorizer(a sdkserver.TenantTargetAuthorizer) {
	m.authz = a
}

// Compile-time: a module written against the SDK names is the server's own
// extension -- the aliases are the pkg/apimodule declarations, not copies.
var (
	_ sdkserver.ServiceModule           = (*targetAwareModule)(nil)
	_ sdkserver.ModuleTenantTargetAware = (*targetAwareModule)(nil)
	_ apimodule.ModuleTenantTargetAware = (*targetAwareModule)(nil)
	_ apimodule.TenantTargetAuthorizer  = (*fakeTenantTargetAuthorizer)(nil)
	_ sdkserver.TenantTargetAuthorizer  = (*fakeTenantTargetAuthorizer)(nil)
)

// TestSDK_ModuleTenantTargetAware_ReachesTheAuthorizer verifies an
// SDK-written module receives the authorizer via SetTenantTargetAuthorizer
// and can call AuthorizeTenantTarget through it, entirely through SDK
// names (go-qrdb#587).
func TestSDK_ModuleTenantTargetAware_ReachesTheAuthorizer(t *testing.T) {
	m := &targetAwareModule{}
	wantErr := errors.New("denied")
	fake := &fakeTenantTargetAuthorizer{err: wantErr}

	m.SetTenantTargetAuthorizer(fake)
	if m.authz == nil {
		t.Fatal("SetTenantTargetAuthorizer did not record the authorizer")
	}

	err := m.authz.AuthorizeTenantTarget(context.Background(), "acme", permission.DatabasesRead)
	if !errors.Is(err, wantErr) {
		t.Errorf("AuthorizeTenantTarget err = %v, want the fake's canned denial", err)
	}
	if fake.gotTenantID != "acme" || fake.gotPerm != permission.DatabasesRead {
		t.Errorf("fake saw (%q, %s), want (%q, %s)", fake.gotTenantID, fake.gotPerm, "acme", permission.DatabasesRead)
	}
}
