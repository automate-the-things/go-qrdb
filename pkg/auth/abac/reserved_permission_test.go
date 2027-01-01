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

package abac

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	reservedProbe       permission.Permission = "abac_reserved_probe:act"
	reservedProbeHolder                       = "abac-probe-service"
)

func init() {
	permission.Register(reservedProbe)
	permission.RegisterScope(permission.ScopeSelf, reservedProbe)
	permission.ReserveFor(reservedProbeHolder, reservedProbe)
}

// probeDecorator returns a decorator over inner whose one platform-wide
// policy has effect on every action of the probe's resource.
func probeDecorator(t *testing.T, inner auth.Authorizer, effect Effect) auth.Authorizer {
	t.Helper()
	authz, err := Decorate(inner, WithPolicies([]*Policy{testPolicy("probe", tenantid.System, Rule{
		Name:      "probe",
		Effect:    effect,
		Actions:   []string{"act", "read"},
		Resources: []string{permission.Resource(reservedProbe)},
	})}))
	if err != nil {
		t.Fatalf("Decorate() error = %v", err)
	}
	return authz
}

func TestDecorator_PolicyAllowGivesNoReservedPermission(t *testing.T) {
	ask := func(authz auth.Authorizer, id *auth.Identity, action string) error {
		ctx := tenant.WithTenantID(context.Background(), tenantid.System)
		return authz.Authorize(ctx, id, permission.Resource(reservedProbe), action)
	}
	holder := auth.NewServicePrincipal(reservedProbeHolder, tenantid.System, []string{reservedProbe.String()})

	t.Run("another identity", func(t *testing.T) {
		inner := &fakeAuthorizer{} // inner would ALLOW
		authz := probeDecorator(t, inner, EffectAllow)
		if err := ask(authz, testIdentity("alice", tenantid.System), "read"); err != nil {
			t.Fatalf("precondition: the policy does not allow the action beside the reserved one: %v", err)
		}
		for name, id := range map[string]*auth.Identity{
			"a user":                    testIdentity("alice", tenantid.System, "admin"),
			"another service principal": auth.NewServicePrincipal("other", tenantid.System, []string{reservedProbe.String()}),
		} {
			err := ask(authz, id, "act")
			if !errors.Is(err, auth.ErrUnauthorized) {
				t.Errorf("%s: err = %v, want auth.ErrUnauthorized", name, err)
			} else if !strings.Contains(err.Error(), reservedProbe.String()) {
				t.Errorf("%s: message %q does not name the permission", name, err)
			}
		}
		if err := ask(authz, nil, "act"); !errors.Is(err, auth.ErrUnauthenticated) {
			t.Errorf("no identity: err = %v, want auth.ErrUnauthenticated", err)
		}
		if inner.calls != 0 {
			t.Errorf("inner authorizer consulted %d times, want 0", inner.calls)
		}
	})

	t.Run("the holder is decided by the inner authorizer", func(t *testing.T) {
		inner := &fakeAuthorizer{err: fakeDeniedError{}}
		authz := probeDecorator(t, inner, EffectAllow)
		var denied fakeDeniedError
		if err := ask(authz, holder, "act"); !errors.As(err, &denied) {
			t.Errorf("err = %v, want the inner authorizer's refusal", err)
		}
		inner.err = nil
		if err := ask(authz, holder, "act"); err != nil {
			t.Errorf("err = %v, want the inner authorizer's allow", err)
		}
		if inner.calls != 2 {
			t.Errorf("inner authorizer consulted %d times, want 2", inner.calls)
		}
	})

	t.Run("an explicit deny stands for the holder", func(t *testing.T) {
		inner := &fakeAuthorizer{}
		var denied *PolicyDeniedError
		if err := ask(probeDecorator(t, inner, EffectDeny), holder, "act"); !errors.As(err, &denied) {
			t.Errorf("err = %v, want *PolicyDeniedError", err)
		}
	})
}
