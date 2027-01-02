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

package lifecyclerequest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// authorizerFunc is an authorizer made of its one method.
type authorizerFunc func(ctx context.Context, id *auth.Identity, resource, action string) error

func (f authorizerFunc) Authorize(ctx context.Context, id *auth.Identity, resource, action string) error {
	return f(ctx, id, resource, action)
}

func allowAll(context.Context, *auth.Identity, string, string) error { return nil }

func denyAll(context.Context, *auth.Identity, string, string) error { return errors.New("denied") }

// newTestRegistry returns a registry that knows the kind tenant.
func newTestRegistry(t *testing.T, authorize authorizerFunc) *Registry {
	t.Helper()
	r, err := NewRegistry(authorize)
	require.NoError(t, err)
	require.NoError(t, r.RegisterKind(KindTenant))
	return r
}

// testSource may ask to suspend and resume a tenant for billing.
func testSource(name, principal string) Source {
	return Source{
		Name:      name,
		Principal: principal,
		Grants:    []Grant{{ActionSuspend, KindTenant}, {ActionResume, KindTenant}},
		Reasons:   []Reason{ReasonBilling},
	}
}

func suspend(source string) Request {
	return Request{Source: source, Kind: KindTenant, Target: "acme", Action: ActionSuspend, Reason: ReasonBilling}
}

func principal(name string) *auth.Identity {
	return auth.NewServicePrincipal(name, tenantid.System, nil)
}

func person(tenant string) *auth.Identity {
	id := &auth.Identity{TenantID: tenant}
	id.BindUser(7, "alice")
	return id
}

func requireNotSource(t *testing.T, err error, source string, why error) {
	t.Helper()
	var refused *NotSourceError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, source, refused.Source)
	require.ErrorIs(t, err, why, "the rule's reason is kept")
}

func requireUnknown(t *testing.T, err error, role NameRole, name string) {
	t.Helper()
	var unknown *UnknownError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, UnknownError{role, name}, *unknown)
}

func TestNewRegistry_RefusesNoAuthorizer(t *testing.T) {
	r, err := NewRegistry(nil)
	var missing *AuthorizerRequiredError
	require.ErrorAs(t, err, &missing)
	assert.Nil(t, r)
}

func TestRegistry_RefusesUnknownKindAndSource(t *testing.T) {
	r, err := NewRegistry(authorizerFunc(allowAll))
	require.NoError(t, err)
	crm := principal("crm-svc")

	requireUnknown(t, r.Check(t.Context(), crm, suspend("crm")), RoleKind, KindTenant)
	requireUnknown(t, r.RegisterSource(testSource("crm", "crm-svc")), RoleKind, KindTenant)
	require.NoError(t, r.RegisterKind(KindTenant))
	requireUnknown(t, r.Check(t.Context(), crm, suspend("crm")), RoleSource, "crm")
	requireUnknown(t, r.Check(t.Context(), crm, suspend("")), RoleSource, "")

	require.NoError(t, r.RegisterSource(testSource("crm", "crm-svc")))
	require.NoError(t, r.Check(t.Context(), crm, suspend("crm")))
	req := suspend("crm")
	req.Kind = "device"
	requireUnknown(t, r.Check(t.Context(), crm, req), RoleKind, "device")
}

func TestRegistry_RefusesAMalformedOrTakenKind(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	for _, kind := range []string{"", "Tenant", "a/b", "1st"} {
		assert.Equal(t, &MalformedNameError{RoleKind, kind}, r.RegisterKind(kind))
	}
	assert.Equal(t, &AlreadyRegisteredError{RoleKind, KindTenant}, r.RegisterKind(KindTenant))
}

func TestRegistry_RefusesABuiltInSourceName(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	r.SetManual(true)
	crm := principal("crm-svc")
	for _, name := range []string{SourceTenant, SourceManual} {
		source := testSource(name, "crm-svc")
		assert.Equal(t, &BuiltInSourceError{name}, r.RegisterSource(source))
		assert.Equal(t, &BuiltInSourceError{name}, r.ReplaceDeploymentSources([]Source{source}))
		var refused *NotSourceError
		require.ErrorAs(t, r.Check(t.Context(), crm, suspend(name)), &refused, "the built-in rule stands")
	}
}

func TestRegistry_RefusesATakenSourceName(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	require.NoError(t, r.RegisterSource(testSource("crm", "crm-svc")))
	require.NoError(t, r.ReplaceDeploymentSources([]Source{testSource("erp", "erp-svc")}))

	takenCRM := &AlreadyRegisteredError{RoleSource, "crm"}
	assert.Equal(t, takenCRM, r.RegisterSource(testSource("crm", "other-svc")))
	assert.Equal(t, takenCRM, r.ReplaceDeploymentSources([]Source{testSource("crm", "other-svc")}))
	assert.Equal(t, &AlreadyRegisteredError{RoleSource, "erp"}, r.RegisterSource(testSource("erp", "other-svc")))
	assert.Equal(t, &AlreadyRegisteredError{RoleSource, "shop"},
		r.ReplaceDeploymentSources([]Source{testSource("shop", "shop-svc"), testSource("shop", "other-svc")}))

	for _, name := range []string{"crm", "erp"} {
		require.NoError(t, r.Check(t.Context(), principal(name+"-svc"), suspend(name)))
		requireNotSource(t, r.Check(t.Context(), principal("other-svc"), suspend(name)), name, errOtherPrincipal)
	}
}

func TestRegistry_ActionOutsideTheGrantRefused(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	require.NoError(t, r.RegisterKind("device"))
	source := testSource("crm", "crm-svc")
	source.Grants = []Grant{{ActionSuspend, KindTenant}, {ActionDelete, "device"}}
	require.NoError(t, r.RegisterSource(source))
	crm := principal("crm-svc")

	require.NoError(t, r.Check(t.Context(), crm, suspend("crm")))
	for _, pair := range []Grant{
		{ActionDelete, KindTenant}, // granted on the other kind only
		{ActionSuspend, "device"},
		{ActionResume, KindTenant},
		{"", KindTenant},
	} {
		req := suspend("crm")
		req.Action, req.Kind = pair.Action, pair.Kind
		assert.Equal(t, &ActionNotGrantedError{"crm", pair.Action, pair.Kind}, r.Check(t.Context(), crm, req))

		requireNotSource(t, r.Check(t.Context(), principal("erp-svc"), req), "crm", errOtherPrincipal)
	}
}

func TestRegistry_ReasonOutsideTheListRefused(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	source := testSource("crm", "crm-svc")
	source.Reasons = []Reason{ReasonBilling, ReasonLegal}
	require.NoError(t, r.RegisterSource(source))
	crm := principal("crm-svc")

	for _, reason := range source.Reasons {
		req := suspend("crm")
		req.Reason = reason
		require.NoError(t, r.Check(t.Context(), crm, req))
	}
	for _, reason := range []Reason{ReasonAbuse, "spite", ""} {
		req := suspend("crm")
		req.Reason = reason
		assert.Equal(t, &ReasonNotGrantedError{"crm", reason}, r.Check(t.Context(), crm, req))
	}
}

func TestRegistry_ManualRefusedWhileOff(t *testing.T) {
	r := newTestRegistry(t, allowAll)
	admin := person(tenantid.System)

	require.Equal(t, &ManualOffError{}, r.Check(t.Context(), admin, suspend(SourceManual)), "off by default")
	r.SetManual(true)
	require.NoError(t, r.Check(t.Context(), admin, suspend(SourceManual)))
	r.SetManual(false)
	require.Equal(t, &ManualOffError{}, r.Check(t.Context(), admin, suspend(SourceManual)))
}

func TestRegistry_PluginSourceWithNoLimitRefused(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	source := testSource("guard", "ext.acme.guard")
	plugin := principal("ext.acme.guard")

	assert.Equal(t, &LimitRequiredError{"guard"}, r.RegisterSource(source))
	assert.Equal(t, &LimitRequiredError{"guard"}, r.ReplaceDeploymentSources([]Source{source}))
	requireUnknown(t, r.Check(t.Context(), plugin, suspend("guard")), RoleSource, "guard")

	source.Limit = Limit{Targets: 5, Window: time.Hour}
	require.NoError(t, r.RegisterSource(source))
	require.NoError(t, r.Check(t.Context(), plugin, suspend("guard")))
}

func TestRegistry_ReplacesTheDeploymentsSourcesWhileRunning(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	require.NoError(t, r.RegisterSource(testSource("layer", "layer-svc")))
	check := func(name string) error { return r.Check(t.Context(), principal(name+"-svc"), suspend(name)) }

	first := []Source{testSource("crm", "crm-svc"), testSource("old", "old-svc")}
	second := []Source{testSource("crm", "crm-svc"), testSource("new", "new-svc")}
	require.NoError(t, r.ReplaceDeploymentSources(first))
	require.NoError(t, check("old"))
	requireUnknown(t, check("new"), RoleSource, "new")

	// A source in both sets answers through every replacement.
	var readers sync.WaitGroup
	failed := make(chan error, 4)
	for range cap(failed) {
		readers.Go(func() {
			for range 500 {
				if err := errors.Join(check("crm"), check("layer")); err != nil {
					failed <- err
					return
				}
			}
		})
	}
	for i := range 200 {
		sources := first
		if i%2 == 1 {
			sources = second
		}
		require.NoError(t, r.ReplaceDeploymentSources(sources))
		r.SetManual(i%2 == 0)
		require.NoError(t, r.RegisterKind(fmt.Sprintf("kind-%d", i)))
	}
	readers.Wait()
	close(failed)
	for err := range failed {
		t.Error(err)
	}

	require.NoError(t, check("new"))
	requireUnknown(t, check("old"), RoleSource, "old")

	t.Run("a refused set leaves the earlier one", func(t *testing.T) {
		bad := testSource("bad", "")
		require.Equal(t, &MalformedNameError{RolePrincipal, ""},
			r.ReplaceDeploymentSources([]Source{testSource("old", "old-svc"), bad}))
		require.NoError(t, check("new"))
		requireUnknown(t, check("old"), RoleSource, "old")
	})

	t.Run("the caller's slices are not the registry's", func(t *testing.T) {
		second[1].Grants[0].Action = ActionDelete
		second[1].Reasons[0] = ReasonAbuse
		require.NoError(t, check("new"))
	})

	t.Run("an empty set removes only the deployment's", func(t *testing.T) {
		require.NoError(t, r.ReplaceDeploymentSources(nil))
		requireUnknown(t, check("crm"), RoleSource, "crm")
		require.NoError(t, check("layer"))
	})
}
