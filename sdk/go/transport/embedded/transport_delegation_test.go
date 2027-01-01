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

package embedded

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestIssueDelegation_Success(t *testing.T) {
	var got *service.IssueDelegationRequest
	mock := &mockCertEnrollmentServicer{
		issueDelegationFn: func(_ context.Context, req *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
			got = req
			return &service.IssuedDelegation{
				TenantID: req.TenantID, Principal: req.Principal, Scope: req.Scope,
				CertPEM: []byte("cert"), Serial: "d1", NotAfter: testTime(),
			}, nil
		},
	}
	tr := newAuthTransport(t, WithCertEnrollment(mock))

	issued, err := tr.IssueDelegation(tenant.WithTenantID(context.Background(), "tenant-a"), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: "csr-bytes", TTL: "15m",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The tenant is always the caller's own; the request cannot name one.
	if got.TenantID != "tenant-a" || got.Principal != "billing" || !slices.Equal(got.Scope, []string{"kv:get"}) ||
		string(got.CSRPEM) != "csr-bytes" || got.TTL != 15*time.Minute {
		t.Errorf("service received %+v", got)
	}
	if issued.TenantID != "tenant-a" || issued.CertPEM != "cert" || issued.Serial != "d1" || !issued.NotAfter.Equal(testTime()) {
		t.Errorf("issued = %+v", issued)
	}
}

func TestIssueDelegation_NoTTL(t *testing.T) {
	mock := &mockCertEnrollmentServicer{
		issueDelegationFn: func(_ context.Context, req *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
			if req.TTL != 0 {
				t.Errorf("expected zero TTL, got %v", req.TTL)
			}
			return &service.IssuedDelegation{TenantID: req.TenantID}, nil
		},
	}
	tr := newAuthTransport(t, WithCertEnrollment(mock))

	if _, err := tr.IssueDelegation(tenant.WithTenantID(context.Background(), "tenant-a"), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: "csr-bytes",
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestIssueDelegation_InvalidTTL(t *testing.T) {
	mock := &mockCertEnrollmentServicer{
		issueDelegationFn: func(context.Context, *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
			t.Fatal("the service must not be called with an invalid TTL")
			return nil, nil
		},
	}
	tr := newAuthTransport(t, WithCertEnrollment(mock))

	if _, err := tr.IssueDelegation(tenant.WithTenantID(context.Background(), "tenant-a"), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: "csr-bytes", TTL: "soon",
	}); err == nil {
		t.Fatal("expected error for invalid TTL, got nil")
	}
}

func TestIssueDelegation_NilService(t *testing.T) {
	tr := newAuthTransport(t)
	_, err := tr.IssueDelegation(context.Background(), &transport.IssueDelegationRequest{Principal: "billing"})
	assertNotImplementedError(t, err, "IssueDelegation")
}

func TestIssueDelegation_ServiceError(t *testing.T) {
	denied := &service.DelegationDeniedError{Reason: "a delegated caller cannot delegate"}
	mock := &mockCertEnrollmentServicer{
		issueDelegationFn: func(context.Context, *service.IssueDelegationRequest) (*service.IssuedDelegation, error) {
			return nil, denied
		},
	}
	tr := newAuthTransport(t, WithCertEnrollment(mock))

	_, err := tr.IssueDelegation(tenant.WithTenantID(context.Background(), "tenant-a"), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: "csr-bytes",
	})
	if !errors.Is(err, denied) {
		t.Fatalf("err = %v (%T); want the service's refusal", err, err)
	}
}
