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

package serviceprincipal

import (
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func wantRefused(t *testing.T, what string, err error, reason string) {
	t.Helper()
	var refused *auth.ServiceLoginRefusedError
	if !errors.As(err, &refused) || refused.Reason != reason {
		t.Errorf("%s: err = %v, want a refusal for %q", what, err, reason)
	}
}

func TestLoginLookupNeedsThisPackagesStore(t *testing.T) {
	_, _, s := newBinding(t)
	if LoginLookup(s) == nil {
		t.Error("no lookup over a store of this package")
	}
	if LoginLookup(nil) != nil || LoginLookup(struct{ Store }{s}) != nil {
		t.Error("a lookup over a store it cannot read")
	}
}

func TestLoginByCertificate(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx, look := in("acme"), LoginLookup(s)
	p := mustCreate(t, s, ctx, "billing")
	bound := mustBind(t, s, ctx, p.ID, issuerA, "worker").Credentials[0]

	want := auth.ServiceLogin{TenantID: "acme", PrincipalID: p.ID, CredentialID: bound.ID, Name: "billing"}
	if got, err := look.ServiceByCertificate(t.Context(), "acme", issuerA, "worker"); err != nil || got != want {
		t.Fatalf("bound certificate = %+v, %v; want %+v", got, err, want)
	}
	if got, err := look.ServiceByCredential(t.Context(), "acme", p.ID, bound.ID); err != nil || got != want {
		t.Fatalf("held credential = %+v, %v; want %+v", got, err, want)
	}
	for what, c := range map[string][3]string{
		"another name":   {"acme", issuerA, "other"},
		"another issuer": {"acme", issuerB, "worker"},
		"another tenant": {"other", issuerA, "worker"},
	} {
		_, err := look.ServiceByCertificate(t.Context(), c[0], c[1], c[2])
		wantRefused(t, what, err, refusedCertificate)
	}
	for what, c := range map[string][3]string{
		"another tenant's credential": {"other", p.ID, bound.ID},
		"another credential":          {"acme", p.ID, uuid.NewString()},
		"another principal":           {"acme", uuid.NewString(), bound.ID},
	} {
		_, err := look.ServiceByCredential(t.Context(), c[0], c[1], c[2])
		wantRefused(t, what, err, refusedRemoved)
	}

	// A claim whose record does not hold the binding proves nothing.
	if err := kv.Put(t.Context(), certificateKey("acme", issuerB, "worker"), []byte(p.ID)); err != nil {
		t.Fatal(err)
	}
	_, err := look.ServiceByCertificate(t.Context(), "acme", issuerB, "worker")
	wantRefused(t, "claim without binding", err, refusedCertificate)

	if _, err := s.Disable(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	_, err = look.ServiceByCertificate(t.Context(), "acme", issuerA, "worker")
	wantRefused(t, "disabled", err, refusedDisabled)
	_, err = look.ServiceByCredential(t.Context(), "acme", p.ID, bound.ID)
	wantRefused(t, "disabled, forwarded", err, refusedDisabled)

	if _, err := s.Unbind(ctx, p.ID, bound.ID); err != nil {
		t.Fatal(err)
	}
	_, err = look.ServiceByCertificate(t.Context(), "acme", issuerA, "worker")
	wantRefused(t, "unbound", err, refusedCertificate)
}

func TestLoginByClientCredential(t *testing.T) {
	_, secrets, s := newBinding(t)
	ctx, look := in("acme"), LoginLookup(s)
	p := mustCreate(t, s, ctx, "billing")
	c, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	cert := mustBind(t, s, ctx, p.ID, issuerA, "worker")
	login := func(id, secret string) (auth.ServiceLogin, error) {
		return look.ServiceByClientCredential(t.Context(), id, []byte(secret))
	}

	want := auth.ServiceLogin{TenantID: "acme", PrincipalID: p.ID, CredentialID: c.CredentialID, Name: "billing"}
	if got, err := login(c.ClientID, c.Secret); err != nil || got != want {
		t.Fatalf("login = %+v, %v; want %+v", got, err, want)
	}
	for what, in := range map[string][2]string{
		"wrong secret":                {c.ClientID, "x" + c.Secret[1:] + "y"},
		"no secret":                   {c.ClientID, ""},
		"another credential's secret": {c.ClientID, second.Secret},
		"another tenant":              {"other" + strings.TrimPrefix(c.ClientID, "acme"), c.Secret},
		"unknown principal":           {clientID("acme", uuid.NewString(), c.CredentialID), c.Secret},
		"unknown credential":          {clientID("acme", p.ID, uuid.NewString()), c.Secret},
		"a certificate binding":       {clientID("acme", p.ID, cert.Credentials[2].ID), c.Secret},
		"no client identifier":        {"billing", c.Secret},
	} {
		_, err := login(in[0], in[1])
		wantRefused(t, what, err, refusedClient)
		if err != nil && strings.Contains(err.Error(), c.Secret) {
			t.Errorf("%s: the refusal shows the secret", what)
		}
	}

	if _, err := s.Disable(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	_, err = login(c.ClientID, c.Secret)
	wantRefused(t, "disabled", err, refusedDisabled)
	_, err = login(c.ClientID, second.Secret)
	wantRefused(t, "disabled, wrong secret", err, refusedClient)

	// The record still names a secret that is gone.
	if err := secrets.CredentialDelete(ctx, secretName(p.ID, c.CredentialID)); err != nil {
		t.Fatal(err)
	}
	_, err = login(c.ClientID, c.Secret)
	wantRefused(t, "secret gone", err, refusedClient)
}

// A read that failed is not a verdict: it is never a refusal, and never a
// login.
func TestLoginReadFailures(t *testing.T) {
	kv, secrets, s := newBinding(t)
	ctx, look := in("acme"), LoginLookup(s)
	p := mustCreate(t, s, ctx, "billing")
	mustBind(t, s, ctx, p.ID, issuerA, "worker")
	c, err := s.CreateClientCredential(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	client := func() error {
		_, err := look.ServiceByClientCredential(t.Context(), c.ClientID, []byte(c.Secret))
		return err
	}
	certificate := func() error {
		_, err := look.ServiceByCertificate(t.Context(), "acme", issuerA, "worker")
		return err
	}
	want := func(what string, err, cause error) {
		t.Helper()
		var refused *auth.ServiceLoginRefusedError
		if !errors.Is(err, cause) || errors.As(err, &refused) {
			t.Errorf("%s: err = %v, want the failure itself", what, err)
		}
	}

	secrets.readErr = boom
	want("secret read", client(), boom)
	secrets.readErr = nil
	secrets.strategyErr = boom
	want("strategy read", client(), boom)
	secrets.strategyErr = nil
	secrets.strategy = credentials.StrategyManual
	want("a store that keeps nothing", client(), ErrNoSecretStore)
	secrets.strategy = credentials.StrategyBarrier

	key := certificateKey("acme", issuerA, "worker")
	for what, at := range map[string]string{"claim": key, "record": primaryKey("acme", p.ID)} {
		kv.get = func(k string) error {
			if k == at {
				return boom
			}
			return nil
		}
		want(what+" read", certificate(), boom)
	}
	// The loop runs in map order, so the failing key is set again here.
	kv.get = func(k string) error {
		if k == primaryKey("acme", p.ID) {
			return boom
		}
		return nil
	}
	want("record read by client", client(), boom)
	kv.get = nil

	routed, err := NewRoutingStore(resolver{})
	if err != nil {
		t.Fatal(err)
	}
	look = LoginLookup(routed)
	_, err = look.ServiceByCertificate(t.Context(), "sealed", issuerA, "worker")
	want("sealed, certificate", err, tenant.ErrTenantSealed)
	_, err = look.ServiceByClientCredential(t.Context(), clientID("sealed", p.ID, c.CredentialID), []byte(c.Secret))
	want("sealed, client", err, tenant.ErrTenantSealed)
	_, err = look.ServiceByCredential(t.Context(), "sealed", p.ID, c.CredentialID)
	want("sealed, forwarded", err, tenant.ErrTenantSealed)
}

// What a delegation rests on: the record of one tenant, by name or by
// identifier, and whether it is active.
func TestServiceRecord(t *testing.T) {
	kv, _, s := newBinding(t)
	ctx, look := in("acme"), LoginLookup(s)
	p := mustCreate(t, s, ctx, "billing")
	type lookup func(tenantID, id, name string) (auth.ServiceRecord, bool, error)
	lookups := map[string]lookup{
		"by name": func(tenantID, _, name string) (auth.ServiceRecord, bool, error) {
			return look.ServiceRecordByName(t.Context(), tenantID, name)
		},
		"by identifier": func(tenantID, id, _ string) (auth.ServiceRecord, bool, error) {
			return look.ServiceRecordByID(t.Context(), tenantID, id)
		},
	}
	state := func(what string, want auth.ServiceRecord, wantFound bool) {
		t.Helper()
		for by, find := range lookups {
			if got, found, err := find("acme", p.ID, "billing"); err != nil || found != wantFound || got != want {
				t.Errorf("%s, %s: %+v, %v, %v; want %+v, %v", what, by, got, found, err, want, wantFound)
			}
		}
	}
	record := auth.ServiceRecord{TenantID: "acme", PrincipalID: p.ID, Active: true}
	state("active", record, true)
	for by, find := range lookups {
		if got, found, err := find("globex", p.ID, "billing"); err != nil || found {
			t.Errorf("another tenant, %s: %+v, %v, %v; want nothing", by, got, found, err)
		}
	}
	boom := errors.New("boom")
	for what, at := range map[string]string{"by name": nameKey("acme", "billing"), "by identifier": primaryKey("acme", p.ID)} {
		kv.get = func(k string) error {
			if k == at {
				return boom
			}
			return nil
		}
		if got, found, err := lookups[what]("acme", p.ID, "billing"); !errors.Is(err, boom) || found {
			t.Errorf("failed read, %s: %+v, %v, %v; want the failure", what, got, found, err)
		}
	}
	kv.get = nil

	if _, err := s.Disable(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	record.Active = false
	state("disabled", record, true)
	if _, err := s.Delete(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	state("deleted", auth.ServiceRecord{}, false)
}
