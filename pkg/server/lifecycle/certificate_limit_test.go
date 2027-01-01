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

package lifecycle_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// signingRequest is a PEM certificate signing request over a new key.
func signingRequest(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "any"}}, key)
	if err != nil {
		t.Fatalf("CreateCertificateRequest: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
}

// Every way a tenant's certificate is issued on a node is held to the limit
// and answers with the quota error; revoking one frees its place.
func TestCertificateQuota_EveryIssuingPathIsHeldToTheLimit(t *testing.T) {
	node, ctx := newQuotaTenantOn(t, buildSealedSeamNode(t, lifecycle.Infra{RegistrationMode: "open", ClusterTrustDomain: "cluster.example.com"}),
		&quota.Quotas{MaxCertificates: new(int64(1))})
	if _, err := createAccount(ctx, node, "one"); err != nil {
		t.Fatalf("create: %v", err)
	}
	invited, err := node.Invitations.InviteUser(ctx, &service.InviteUserRequest{TenantID: "acme", Username: "invited"})
	if err != nil {
		t.Fatalf("InviteUser: %v", err)
	}
	sign := func() (*service.EnrolledCertificate, error) {
		return node.CertEnrollment.SignCertificate(ctx, &service.SignCertificateRequest{
			TenantID: "acme", Username: "one", CSRPEM: signingRequest(t), TTL: time.Hour,
		})
	}
	first, err := sign()
	if err != nil {
		t.Fatalf("the certificate within the limit: %v", err)
	}

	_, err = sign()
	wantExceeded(t, err, quota.ResourceCertificates)

	_, err = node.CertEnrollment.IssueDelegation(ctx, &service.IssueDelegationRequest{
		TenantID: "acme", Principal: "billing", Scope: []string{string(permission.UsersRead)},
		CSRPEM: signingRequest(t), TTL: time.Hour,
	})
	wantExceeded(t, err, quota.ResourceCertificates)

	_, err = node.Registration.Register(context.Background(), &service.RegistrationRequest{
		TenantID: "acme", Username: "registered", CSRPEM: signingRequest(t),
	})
	wantExceeded(t, err, quota.ResourceCertificates)
	var missing *user.UserNotFoundError
	if _, err := node.User.GetUserByUsername(ctx, "acme", "registered"); !errors.As(err, &missing) {
		t.Fatalf("the account of a refused registration: %v, want *user.UserNotFoundError", err)
	}

	redeem := func(token string) error {
		_, err := node.Invitations.RedeemInvitation(context.Background(), &service.RedeemInvitationRequest{
			TenantID: "acme", Token: token, CSRPEM: signingRequest(t),
		})
		return err
	}
	wantExceeded(t, redeem(invited.Token), quota.ResourceCertificates)

	if _, err := node.CertProv.RevokeCert(ctx, first.Serial); err != nil {
		t.Fatalf("RevokeCert: %v", err)
	}
	// The refused redemption used its token; the account is invited again.
	var used *service.InvitationInvalidError
	if err := redeem(invited.Token); !errors.As(err, &used) {
		t.Fatalf("a second redemption: %v, want *service.InvitationInvalidError", err)
	}
	again, err := node.Invitations.InviteUser(ctx, &service.InviteUserRequest{TenantID: "acme", Username: "invited"})
	if err != nil {
		t.Fatalf("InviteUser again: %v", err)
	}
	if err := redeem(again.Token); err != nil {
		t.Fatalf("issue after the revocation: %v", err)
	}
	_, err = sign()
	wantExceeded(t, err, quota.ResourceCertificates)
}

// What a layer above the node counts for a tenant is added to the tenant's
// own certificates.
func TestCertificateQuota_ALayersCountIsAdded(t *testing.T) {
	dimensions := quota.NewRegistry(false)
	if err := dimensions.AddCount("layer", quota.ResourceCertificates.String(),
		func(context.Context, string) (int64, error) { return 1, nil }); err != nil {
		t.Fatalf("AddCount: %v", err)
	}
	node, _ := newQuotaTenantOn(t, buildSealedSeamNode(t, lifecycle.Infra{Dimensions: dimensions, ClusterTrustDomain: "cluster.example.com"}),
		&quota.Quotas{MaxCertificates: new(int64(2))})

	if err := issueOnNode(t, node.CertProv, "acme"); err != nil {
		t.Fatalf("the certificate within the limit: %v", err)
	}
	wantExceeded(t, issueOnNode(t, node.CertProv, "acme"), quota.ResourceCertificates)
}
