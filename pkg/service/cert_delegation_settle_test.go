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

package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert"
)

// errIssuerRefused is what refusingIssuer answers.
var errIssuerRefused = errors.New("issuer refused")

// refusingIssuer is a certificate provider that issues nothing.
type refusingIssuer struct{ cert.CertProvider }

func (refusingIssuer) IssueClientCert(context.Context, *cert.IssueRequest) (*cert.IssuedCert, error) {
	return nil, errIssuerRefused
}

// issueBilling issues a delegation to principal billing in tenant acme.
func issueBilling(t *testing.T, svc *CertEnrollmentService) (*IssuedDelegation, error) {
	t.Helper()
	return svc.IssueDelegation(anchorCaller("acme", "alice"), billingRequest(t))
}

// mintBilling stores acme's policy for principal billing and mints under it.
func mintBilling(t *testing.T, svc *CertEnrollmentService) (*IssuedDelegation, error) {
	t.Helper()
	if _, err := svc.PutDelegationPolicy(anchorCaller("acme", "alice"), billingPolicy()); err != nil {
		t.Fatalf("PutDelegationPolicy: %v", err)
	}
	return svc.MintDelegation(servicePrincipalCtx("billing"), &MintDelegationRequest{TenantID: "acme", CSRPEM: delegationCSR(t)})
}

func TestIssueDelegation_SettlesClientTrustBeforeAnswering(t *testing.T) {
	trust := &countingClientTrust{}
	if _, err := issueBilling(t, newDelegationService(t, WithEnrollmentClientTrust(trust))); err != nil {
		t.Fatalf("IssueDelegation: %v", err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
}

func TestMintDelegation_SettlesClientTrustBeforeAnswering(t *testing.T) {
	trust := &countingClientTrust{}
	if _, err := mintBilling(t, newPolicyService(t, WithEnrollmentClientTrust(trust))); err != nil {
		t.Fatalf("MintDelegation: %v", err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
}

// A refused issuance brought no login CA into use, so it costs no rebuild.
func TestIssueDelegation_RefusalSettlesNoClientTrust(t *testing.T) {
	trust := &countingClientTrust{}
	svc := NewCertEnrollmentService(refusingIssuer{newCertEnrollmentProvider(t)}, nil, nil, WithEnrollmentClientTrust(trust))
	if got, err := issueBilling(t, svc); got != nil || !errors.Is(err, errIssuerRefused) {
		t.Fatalf("IssueDelegation = %+v, %v; want the issuer's refusal", got, err)
	}
	if trust.calls != 0 {
		t.Fatalf("a refused issuance settled client trust %d times, want 0", trust.calls)
	}
}

func TestMintDelegation_RefusalSettlesNoClientTrust(t *testing.T) {
	trust := &countingClientTrust{}
	svc := newPolicyService(t, WithEnrollmentClientTrust(trust))
	svc.certs = refusingIssuer{svc.certs}
	if got, err := mintBilling(t, svc); got != nil || !errors.Is(err, errIssuerRefused) {
		t.Fatalf("MintDelegation = %+v, %v; want the issuer's refusal", got, err)
	}
	if trust.calls != 0 {
		t.Fatalf("a refused issuance settled client trust %d times, want 0", trust.calls)
	}
}

// The delegation is issued whatever the rebuild does, so a failed rebuild is
// logged and the caller still gets the certificate.
func TestIssueDelegation_ClientTrustFailureStillAnswers(t *testing.T) {
	assertTrustFailureStillAnswers(t, newDelegationService, issueBilling)
}

func TestMintDelegation_ClientTrustFailureStillAnswers(t *testing.T) {
	assertTrustFailureStillAnswers(t, newPolicyService, mintBilling)
}

func assertTrustFailureStillAnswers(
	t *testing.T,
	newService func(*testing.T, ...CertEnrollmentOption) *CertEnrollmentService,
	issue func(*testing.T, *CertEnrollmentService) (*IssuedDelegation, error),
) {
	t.Helper()
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	trust := &countingClientTrust{err: errors.New("rebuild failed")}
	got, err := issue(t, newService(t, WithEnrollmentClientTrust(trust)))
	if err != nil || got == nil || len(got.CertPEM) == 0 {
		t.Fatalf("issuance with a failing trust rebuild = %+v, %v; want the certificate", got, err)
	}
	if trust.calls != 1 {
		t.Fatalf("client trust settled %d times, want 1", trust.calls)
	}
	if out := logged.String(); !strings.Contains(out, "rebuild failed") || !strings.Contains(out, "tenant=acme") {
		t.Fatalf("the failed rebuild was not logged with its tenant: %q", out)
	}
}
