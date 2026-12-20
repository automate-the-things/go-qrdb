package wiring

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

type revokerSink struct{ got tenant.CredentialRevoker }

func (s *revokerSink) SetCredentialRevoker(r tenant.CredentialRevoker) { s.got = r }

type statusInvalidations struct {
	middleware.TenantStatusReader
	ids []string
}

func (s *statusInvalidations) Invalidate(id string) { s.ids = append(s.ids, id) }

type decisionInvalidations struct{ ids []string }

func (d *decisionInvalidations) InvalidateTenant(id string) { d.ids = append(d.ids, id) }

// The revoker drops the tenant from the status cache and the RBAC decision
// cache, and refuses an empty id.
func TestCredentialRevoker_InvalidatesStatusAndDecisions(t *testing.T) {
	sink := &revokerSink{}
	status := &statusInvalidations{}
	decisions := &decisionInvalidations{}
	wireCredentialTeardown(sink, status, decisions)
	if sink.got == nil {
		t.Fatal("no revoker wired")
	}
	for range 2 { // idempotent
		if err := sink.got.RevokeTenantCredentials(context.Background(), "acme"); err != nil {
			t.Fatalf("RevokeTenantCredentials: %v", err)
		}
	}
	if len(status.ids) != 2 || status.ids[0] != "acme" {
		t.Fatalf("status invalidations = %v, want acme twice", status.ids)
	}
	if len(decisions.ids) != 2 || decisions.ids[0] != "acme" {
		t.Fatalf("decision invalidations = %v, want acme twice", decisions.ids)
	}
	if err := sink.got.RevokeTenantCredentials(context.Background(), ""); err == nil {
		t.Fatal("RevokeTenantCredentials(\"\") succeeded; want refused")
	}
}

// A tenant service without the wiring is left alone; a status reader or
// authorizer with no cache leaves its step empty.
func TestWireCredentialTeardown_PartialWiring(t *testing.T) {
	wireCredentialTeardown(struct{}{}, nil, nil)
	sink := &revokerSink{}
	wireCredentialTeardown(sink, nil, nil)
	if sink.got == nil {
		t.Fatal("no revoker wired")
	}
	if err := sink.got.RevokeTenantCredentials(context.Background(), "acme"); err != nil {
		t.Fatalf("RevokeTenantCredentials with nothing cached: %v", err)
	}
}
