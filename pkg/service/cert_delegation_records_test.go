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

package service_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

var errRecords = errors.New("records down")

func acmeRecord(id, name string, active bool) authtest.Record {
	return authtest.Record{Name: name, ServiceRecord: auth.ServiceRecord{TenantID: "acme", PrincipalID: id, Active: active}}
}

// serviceCaller is acme's service principal deployer, logged in.
func serviceCaller(t *testing.T) context.Context {
	t.Helper()
	id := authtest.ServiceIdentity(t, auth.ServiceLogin{TenantID: "acme", PrincipalID: "m1", CredentialID: "c1", Name: "deployer"})
	return tenant.WithTenantID(auth.WithIdentity(context.Background(), id), "acme")
}

// delegationActs are the ways a delegation comes to be, each returning
// the grant it made; a policy's is the one it later mints.
func delegationActs(svc *service.CertEnrollmentService) map[string]func(*testing.T, context.Context) (delegation.Grant, error) {
	return map[string]func(*testing.T, context.Context) (delegation.Grant, error){
		"issue": func(t *testing.T, ctx context.Context) (delegation.Grant, error) {
			got, err := svc.IssueDelegation(ctx, &service.IssueDelegationRequest{Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: delegationCSR(t)})
			if err != nil {
				return delegation.Grant{}, err
			}
			g, _ := mintedGrant(t, got.CertPEM)
			return g, nil
		},
		"policy": func(t *testing.T, ctx context.Context) (delegation.Grant, error) {
			if _, err := svc.PutDelegationPolicy(ctx, billingPolicy()); err != nil {
				return delegation.Grant{}, err
			}
			got, err := svc.MintDelegation(servicePrincipalCtx("billing"), &service.MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)})
			if err != nil {
				return delegation.Grant{}, err
			}
			g, _ := mintedGrant(t, got.CertPEM)
			return g, nil
		},
	}
}

// A delegation names the records it rests on: every one its principal's name
// has now, and the service principal that made it.
func TestDelegation_NamesItsRecords(t *testing.T) {
	system := authtest.Record{Name: "billing", ServiceRecord: auth.ServiceRecord{TenantID: tenantid.System, PrincipalID: "s1", Active: true}}
	other := authtest.Record{Name: "billing", ServiceRecord: auth.ServiceRecord{TenantID: "globex", PrincipalID: "g1", Active: false}}
	records := &authtest.Services{Records: []authtest.Record{system, other, acmeRecord("h1", "billing", true), acmeRecord("m1", "deployer", true)}}
	want := []delegation.Record{{Tenant: tenantid.System, ID: "s1"}, {Tenant: "acme", ID: "h1"}}
	maker := delegation.Record{Tenant: "acme", ID: "m1"}
	for name, act := range delegationActs(newPolicyService(t, service.WithDelegationServices(records, nil))) {
		if g, err := act(t, serviceCaller(t)); err != nil || g.Maker != maker || !slices.Equal(g.Holders, want) {
			t.Errorf("%s by a service: %+v, %v; want maker %+v, holders %+v", name, g, err, maker, want)
		}
		if g, err := act(t, anchorCaller("acme", "alice")); err != nil || !g.Maker.IsZero() || !slices.Equal(g.Holders, want) {
			t.Errorf("%s by a user: %+v, %v; want no maker, holders %+v", name, g, err, want)
		}
	}
	// Nobody it could name: the first form, which every member reads.
	bare := newPolicyService(t, service.WithDelegationServices(&authtest.Services{}, func() error { return errRecords }))
	for name, act := range delegationActs(bare) {
		if g, err := act(t, anchorCaller("acme", "alice")); err != nil || g.NamesRecords() {
			t.Errorf("%s with no record: %+v, %v; want no record named", name, g, err)
		}
	}
}

func TestDelegation_RefusedForItsRecords(t *testing.T) {
	active := []authtest.Record{acmeRecord("h1", "billing", true), acmeRecord("m1", "deployer", true)}
	isDenied := func(err error) bool {
		var denied *service.DelegationDeniedError
		return errors.As(err, &denied)
	}
	isUnavailable := func(err error) bool {
		var unavailable *auth.ServiceLoginUnavailableError
		return errors.As(err, &unavailable) && errors.Is(err, errRecords)
	}
	for name, tc := range map[string]struct {
		records *authtest.Services
		gate    func() error
		want    func(error) bool
	}{
		"its principal is disabled":  {records: &authtest.Services{Records: []authtest.Record{acmeRecord("h1", "billing", false), active[1]}}, want: isDenied},
		"its maker is disabled":      {records: &authtest.Services{Records: []authtest.Record{active[0], acmeRecord("m1", "deployer", false)}}, want: isDenied},
		"its maker is gone":          {records: &authtest.Services{Records: active[:1]}, want: isDenied},
		"the records are unreadable": {records: &authtest.Services{Err: errRecords}, want: isUnavailable},
		"a member would not read it": {
			records: &authtest.Services{Records: active}, gate: func() error { return errRecords },
			want: func(err error) bool { return errors.Is(err, errRecords) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			for act, do := range delegationActs(newPolicyService(t, service.WithDelegationServices(tc.records, tc.gate))) {
				if g, err := do(t, serviceCaller(t)); !tc.want(err) {
					t.Errorf("%s = %+v, %v; want it refused", act, g, err)
				}
			}
		})
	}
	// Without the records, what a service makes could never be void.
	for act, do := range delegationActs(newPolicyService(t)) {
		if g, err := do(t, serviceCaller(t)); !isDenied(err) {
			t.Errorf("%s with no records to read = %+v, %v; want it denied", act, g, err)
		}
	}
}

// A policy written by a service stands no longer than the service does.
func TestMintDelegation_VoidWithThePolicysMaker(t *testing.T) {
	records := &authtest.Services{Records: []authtest.Record{acmeRecord("m1", "deployer", true)}}
	svc := newPolicyService(t, service.WithDelegationServices(records, nil))
	if _, err := svc.PutDelegationPolicy(serviceCaller(t), billingPolicy()); err != nil {
		t.Fatal(err)
	}
	mint := func() error {
		_, err := svc.MintDelegation(servicePrincipalCtx("billing"), &service.MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)})
		return err
	}
	if err := mint(); err != nil {
		t.Fatalf("while its maker is active: %v", err)
	}
	records.SetRecords(acmeRecord("m1", "deployer", false))
	var denied *service.DelegationDeniedError
	if err := mint(); !errors.As(err, &denied) {
		t.Fatalf("once its maker is disabled: err = %v, want *service.DelegationDeniedError", err)
	}
}
