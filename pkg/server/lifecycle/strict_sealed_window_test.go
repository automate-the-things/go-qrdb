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
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestBuildSealServicesOnly_StrictAcceptsCeremonyWithoutSO proves the
// sealed-window composition carries the strict separation posture to the
// initial ceremony without making the system SO mandatory: the SO is
// optional in both postures (docs/SPEC.md), so a strict ceremony that names
// no system SO commits the PINs, leaves the awaiting-init state and issues
// the admin credential.
func TestBuildSealServicesOnly_StrictAcceptsCeremonyWithoutSO(t *testing.T) {
	ctx := context.Background()
	barrier, registry, credSvc := newTestBarrier(t)
	pins := pintest.NewBackend(t)
	ca, _ := ceremonytest.NewCA(t, "strict-test-ca")
	node, err := lifecycle.BuildSealServicesOnly(ctx, lifecycle.Infra{
		DataDir:            t.TempDir(),
		SealBarrier:        barrier,
		BarrierRegistry:    registry,
		CredentialCoreSvc:  credSvc,
		CeremonyCA:         ca,
		ClusterTrustDomain: "cluster.test",
		PINBackend:         pins,
		Logger:             slog.Default(),
		SeparationOfDuties: true,
	})
	if err != nil {
		t.Fatalf("BuildSealServicesOnly: %v", err)
	}
	defer func() { _ = node.Stop(ctx) }()

	core, ok := service.CeremonyServiceCore(node.Ceremony)
	if !ok {
		t.Fatal("CeremonyServiceCore: core service not exposed")
	}
	_, err = core.Initialize(ctx, ca, &ceremony.InitializeOptions{
		SOPin:       pintest.Seal(t, "test-so-pin"),
		UserPin:     pintest.Seal(t, "test-user-pin"),
		AdminCSRPEM: strictTestCSRPEM(t),
	})
	if err != nil {
		t.Fatalf("Initialize without an SO in strict posture: %v", err)
	}
	if !pins.IsInitialized() {
		t.Error("the PINs must be committed")
	}
	if got := core.State(); got == ceremony.StateAwaitingInit {
		t.Errorf("ceremony state = %q, want past %q", got, ceremony.StateAwaitingInit)
	}
	if last, _ := core.LastIssuedAdminCertPEM(); last == nil {
		t.Error("the admin credential must be issued")
	}
}

// TestBuildSealServicesOnly_StrictRefusesAdminAsSO is the other half of the
// posture check above: the SO-less ceremony passes in both postures, so only
// a refusal strict alone makes proves BuildSealServicesOnly handed the
// ceremony the strict posture. Under strict, a system SO named as the
// bootstrap admin is a *ceremony.SystemSORejectedError, refused before the
// PINs are committed.
func TestBuildSealServicesOnly_StrictRefusesAdminAsSO(t *testing.T) {
	ctx := context.Background()
	barrier, registry, credSvc := newTestBarrier(t)
	pins := pintest.NewBackend(t)
	ca, _ := ceremonytest.NewCA(t, "strict-test-ca")
	node, err := lifecycle.BuildSealServicesOnly(ctx, lifecycle.Infra{
		DataDir:            t.TempDir(),
		SealBarrier:        barrier,
		BarrierRegistry:    registry,
		CredentialCoreSvc:  credSvc,
		CeremonyCA:         ca,
		ClusterTrustDomain: "cluster.test",
		PINBackend:         pins,
		Logger:             slog.Default(),
		SeparationOfDuties: true,
	})
	if err != nil {
		t.Fatalf("BuildSealServicesOnly: %v", err)
	}
	defer func() { _ = node.Stop(ctx) }()

	core, ok := service.CeremonyServiceCore(node.Ceremony)
	if !ok {
		t.Fatal("CeremonyServiceCore: core service not exposed")
	}
	_, err = core.Initialize(ctx, ca, &ceremony.InitializeOptions{
		SOPin:       pintest.Seal(t, "test-so-pin"),
		UserPin:     pintest.Seal(t, "test-user-pin"),
		AdminCSRPEM: strictTestCSRPEM(t),
		SOUsername:  "admin",
		SOCSRPEM:    strictTestCSRPEM(t),
	})
	var rejected *ceremony.SystemSORejectedError
	if !errors.As(err, &rejected) {
		t.Fatalf("Initialize naming the admin as SO under strict = %v, want *ceremony.SystemSORejectedError", err)
	}
	if pins.IsInitialized() {
		t.Error("the refused ceremony committed the PINs")
	}
	if got := core.State(); got != ceremony.StateAwaitingInit {
		t.Errorf("ceremony state = %q, want %q", got, ceremony.StateAwaitingInit)
	}
}

// strictTestCSRPEM returns a PEM CSR over a fresh P-256 key.
func strictTestCSRPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: "admin"}}, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der})
}
