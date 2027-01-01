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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestSource_MalformedOrUnknownRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Source)
		want   error
	}{
		{"empty name", func(s *Source) { s.Name = "" }, &MalformedNameError{RoleSource, ""}},
		{"upper-case name", func(s *Source) { s.Name = "Crm" }, &MalformedNameError{RoleSource, "Crm"}},
		{"name ends with a dot", func(s *Source) { s.Name = "crm." }, &MalformedNameError{RoleSource, "crm."}},
		{"name over 64 bytes", func(s *Source) { s.Name = strings.Repeat("a", 65) }, &MalformedNameError{RoleSource, strings.Repeat("a", 65)}},
		{"no principal", func(s *Source) { s.Principal = "" }, &MalformedNameError{RolePrincipal, ""}},
		{"upper-case principal", func(s *Source) { s.Principal = "Ext.acme" }, &MalformedNameError{RolePrincipal, "Ext.acme"}},
		{"principal with a separator", func(s *Source) { s.Principal = "a/b" }, &MalformedNameError{RolePrincipal, "a/b"}},
		{"no grant", func(s *Source) { s.Grants = nil }, &EmptyGrantError{"crm", RoleAction}},
		{"unknown action", func(s *Source) { s.Grants = []Grant{{ActionSuspend, KindTenant}, {"erase", KindTenant}} }, &UnknownError{RoleAction, "erase"}},
		{"unknown kind", func(s *Source) { s.Grants = []Grant{{ActionSuspend, "device"}} }, &UnknownError{RoleKind, "device"}},
		{"no reason", func(s *Source) { s.Reasons = nil }, &EmptyGrantError{"crm", RoleReason}},
		{"unknown reason", func(s *Source) { s.Reasons = []Reason{ReasonBilling, "spite"} }, &UnknownError{RoleReason, "spite"}},
		{"limit with no time", func(s *Source) { s.Limit = Limit{Targets: 3} }, &InvalidLimitError{"crm", Limit{Targets: 3}}},
		{"limit with no targets", func(s *Source) { s.Limit = Limit{Window: time.Hour} }, &InvalidLimitError{"crm", Limit{Window: time.Hour}}},
		{"negative limit", func(s *Source) { s.Limit = Limit{Targets: -1, Window: time.Hour} }, &InvalidLimitError{"crm", Limit{Targets: -1, Window: time.Hour}}},
		{"negative time", func(s *Source) { s.Limit = Limit{Targets: 1, Window: -time.Hour} }, &InvalidLimitError{"crm", Limit{Targets: 1, Window: -time.Hour}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRegistry(t, denyAll)
			source := testSource("crm", "crm-svc")
			tc.change(&source)

			assert.Equal(t, tc.want, r.RegisterSource(source))
			assert.Equal(t, tc.want, r.ReplaceDeploymentSources([]Source{source}))

			var unknown *UnknownError
			require.ErrorAs(t, r.Check(t.Context(), principal("crm-svc"), suspend(source.Name)), &unknown,
				"a refused source is not known")
			assert.Equal(t, UnknownError{RoleSource, source.Name}, *unknown)
		})
	}
}

func TestSource_OnlyItsServicePrincipalMayAct(t *testing.T) {
	r := newTestRegistry(t, allowAll)
	require.NoError(t, r.RegisterSource(testSource("crm", "crm-svc")))
	require.NoError(t, r.Check(t.Context(), principal("crm-svc"), suspend("crm")))

	unmarked := principal("crm-svc")
	unmarked.Metadata = nil
	markOnly := principal("crm-svc")
	markOnly.Subject = "crm-svc"
	for name, id := range map[string]*auth.Identity{
		"another principal":                 principal("erp-svc"),
		"the source's name is no principal": principal("crm"),
		"its namesake in another tenant":    auth.NewServicePrincipal("crm-svc", "acme", nil),
		"its bare name":                     {Subject: "crm-svc", TenantID: tenantid.System},
		"its subject without the mark":      unmarked,
		"its mark without the subject":      markOnly,
		"a person of the system tenant":     person(tenantid.System),
	} {
		t.Run(name, func(t *testing.T) {
			requireNotSource(t, r.Check(t.Context(), id, suspend("crm")), "crm", errOtherPrincipal)
		})
	}
}

func TestSource_NoIdentityOrADelegatedOneMayAct(t *testing.T) {
	r := newTestRegistry(t, allowAll)
	r.SetManual(true)
	require.NoError(t, r.RegisterSource(testSource("crm", "crm-svc")))
	delegated := authtest.NewDelegation(t, delegation.Grant{
		Tenant: "acme", Principal: "crm-svc", Scope: []string{"kv:get"},
	}).Identity(t)
	delegated.TenantOwner = true

	for _, source := range []string{SourceTenant, SourceManual, "crm"} {
		requireNotSource(t, r.Check(t.Context(), nil, suspend(source)), source, errNoIdentity)
		requireNotSource(t, r.Check(t.Context(), delegated, suspend(source)), source, errDelegated)
	}
}

func TestSource_TenantAsksOnlyAboutItself(t *testing.T) {
	r := newTestRegistry(t, denyAll)
	admin := person("acme")
	admin.TenantOwner = true
	ask := func(target string, action Action, reason Reason) Request {
		return Request{Source: SourceTenant, Kind: KindTenant, Target: target, Action: action, Reason: reason}
	}
	for _, action := range []Action{ActionSuspend, ActionResume, ActionDelete, ActionKeep} {
		require.NoError(t, r.Check(t.Context(), admin, ask("acme", action, ReasonOwnerRequest)))
	}

	noTenant := person("")
	noTenant.TenantOwner = true
	systemAdmin := person(tenantid.System)
	systemAdmin.TenantOwner = true
	for name, tc := range map[string]struct {
		id     *auth.Identity
		target string
	}{
		"another tenant's Admin":      {admin, "globex"},
		"the system tenant's Admin":   {systemAdmin, "acme"},
		"a user who is not its Admin": {person("acme"), "acme"},
		"an identity with no tenant":  {noTenant, ""},
		"no target":                   {admin, ""},
	} {
		t.Run(name, func(t *testing.T) {
			err := r.Check(t.Context(), tc.id, ask(tc.target, ActionDelete, ReasonOwnerRequest))
			requireNotSource(t, err, SourceTenant, errNotTenantAdmin)
		})
	}

	var reason *ReasonNotGrantedError
	require.ErrorAs(t, r.Check(t.Context(), admin, ask("acme", ActionSuspend, ReasonBilling)), &reason)
	assert.Equal(t, ReasonNotGrantedError{SourceTenant, ReasonBilling}, *reason)
}

func TestSource_ManualAsksForThePersonsPermission(t *testing.T) {
	errDenied := errors.New("denied")
	holder := person(tenantid.System)
	r := newTestRegistry(t, func(_ context.Context, id *auth.Identity, resource, action string) error {
		if id == holder && resource == "lifecycle" && action == "request:cross" {
			return nil
		}
		return errDenied
	})
	r.SetManual(true)

	for _, action := range allActions() {
		for _, reason := range allReasons() {
			req := Request{Source: SourceManual, Kind: KindTenant, Target: "acme", Action: action, Reason: reason}
			require.NoError(t, r.Check(t.Context(), holder, req))
		}
	}
	requireNotSource(t, r.Check(t.Context(), person(tenantid.System), suspend(SourceManual)), SourceManual, errDenied)

	// These are refused before the authorizer is asked, whatever they hold.
	allowed := newTestRegistry(t, allowAll)
	allowed.SetManual(true)
	requireNotSource(t, allowed.Check(t.Context(), principal("crm-svc"), suspend(SourceManual)), SourceManual, errNotSystemUser)
	requireNotSource(t, allowed.Check(t.Context(), person("acme"), suspend(SourceManual)), SourceManual, errNotSystemUser)
}
