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

package sdk

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// newTestBarrier constructs a minimal in-memory StorageBarrier for the
// re-export tests.
func newTestBarrier(t *testing.T) *StorageBarrier {
	t.Helper()
	barrier, err := NewStorageBarrier(
		slog.Default(),
		NewMemoryBackend(),
		BarrierConfig{RootKeyPath: "test/root-key"},
		NewDeferredSoftwareStrategy(),
	)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	return barrier
}

// TestNewBarrierServiceWithCeremony_WiresDistributors proves the re-exported
// constructors install the ceremony service as the barrier's
// CeremonyDistributor — the wiring qrdbd relies on and that composing
// projects (quicbaas) consume through these re-exports. One distributor now
// serves both key domains (unseal and recovery).
func TestNewBarrierServiceWithCeremony_WiresDistributors(t *testing.T) {
	barrier := newTestBarrier(t)

	ceremonyCore, err := NewCeremonyService(&CeremonyConfig{DataDir: t.TempDir()}, barrier, slog.Default())
	if err != nil {
		t.Fatalf("NewCeremonyService: %v", err)
	}

	svc := NewBarrierServiceWithCeremony(barrier, ceremonyCore)
	if svc == nil {
		t.Fatal("NewBarrierServiceWithCeremony returned nil")
	}
	if barrier.CeremonyDistributor() == nil {
		t.Error("ceremony distributor not installed on the barrier")
	}
}

// TestNewBarrierService_NoCeremony proves the plain constructor leaves the
// distributors unset, so the two re-exports remain distinguishable.
func TestNewBarrierService_NoCeremony(t *testing.T) {
	barrier := newTestBarrier(t)
	svc := NewBarrierService(barrier)
	if svc == nil {
		t.Fatal("NewBarrierService returned nil")
	}
	if barrier.CeremonyDistributor() != nil {
		t.Error("plain barrier service must not install a ceremony distributor")
	}
}

// TestCredentialStrategyBarrierReExport pins the constant's value to the
// canonical pkg/credentials identifier.
func TestCredentialStrategyBarrierReExport(t *testing.T) {
	if CredentialStrategyBarrier != "barrier" {
		t.Fatalf("CredentialStrategyBarrier = %q, want %q", CredentialStrategyBarrier, "barrier")
	}
}

// TestAuthFactorTenantMismatch_IsAnAliasNotACopy is the compile-time half of
// the seam-error contract (docs/auth-factors/architecture.md#the-seams-error-contract):
// a type declared here that merely resembled service.AuthFactorTenantMismatchError,
// rather than aliasing it, would compile and still leave every transport's
// errors.As blind to a value built through this name.
func TestAuthFactorTenantMismatch_IsAnAliasNotACopy(t *testing.T) {
	var _ *service.AuthFactorTenantMismatchError = (*AuthFactorTenantMismatchError)(nil)
}

// newCeremonyBarrierService wires a BarrierService to a real ceremony, the
// configuration under which barrier init refuses the system barrier.
func newCeremonyBarrierService(t *testing.T) BarrierServicer {
	t.Helper()
	barrier := newTestBarrier(t)
	ceremonyCore, err := NewCeremonyService(&CeremonyConfig{DataDir: t.TempDir()}, barrier, slog.Default())
	if err != nil {
		t.Fatalf("NewCeremonyService: %v", err)
	}
	return NewBarrierServiceWithCeremony(barrier, ceremonyCore)
}

// TestSystemBarrierInitRefused_MatchesThroughTheSDK drives the real service
// path: with a ceremony wired, BarrierInitialize refuses, and the refusal is
// caught through the SDK alias without importing pkg/service.
func TestSystemBarrierInitRefused_MatchesThroughTheSDK(t *testing.T) {
	err := newCeremonyBarrierService(t).BarrierInitialize(t.Context(), []byte("passphrase"))

	var target *SystemBarrierInitRefusedError
	if !errors.As(err, &target) {
		t.Fatalf("BarrierInitialize = %T: %v, want *SystemBarrierInitRefusedError", err, err)
	}
}

// TestSystemBarrierInitRefused_ShamirMatchesThroughTheSDK covers the second
// refusing path, BarrierInitializeShamir.
func TestSystemBarrierInitRefused_ShamirMatchesThroughTheSDK(t *testing.T) {
	_, err := newCeremonyBarrierService(t).BarrierInitializeShamir(t.Context(), 2, 3, "")

	var target *SystemBarrierInitRefusedError
	if !errors.As(err, &target) {
		t.Fatalf("BarrierInitializeShamir = %T: %v, want *SystemBarrierInitRefusedError", err, err)
	}
}
