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

package credentials

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// =============================================================================
// Helpers
// =============================================================================

func newManualService(t *testing.T) *CredentialService {
	t.Helper()
	svc, err := NewCredentialService(&Config{Strategy: StrategyManual}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return svc
}

func newBarrierService(t *testing.T) *CredentialService {
	t.Helper()
	barrier := newTestBarrier(t)
	t.Cleanup(func() {
		_ = barrier.Close()
	})
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return svc
}

// expireGrace forces every history entry in the manual meta store to have an
// already-elapsed grace deadline. Use this in place of time.Sleep so tests
// stay synchronous and fast.
func expireGrace(svc *CredentialService, name string) {
	svc.mu.Lock()
	defer svc.mu.Unlock()
	meta := svc.manualMeta[name]
	if meta == nil {
		return
	}
	past := time.Now().Add(-time.Hour)
	for i := range meta.History {
		meta.History[i].GraceUntil = past
	}
}

// expireBarrierGrace rewrites the on-disk meta for name so every grace entry
// is already in the past. Avoids time.Sleep in barrier tests.
func expireBarrierGrace(t *testing.T, svc *CredentialService, name string) {
	t.Helper()
	ctx := context.Background()
	past := time.Now().Add(-time.Hour)
	if err := svc.updateBarrierMeta(ctx, name, "write meta", func(meta *credentialMeta) bool {
		for i := range meta.History {
			meta.History[i].GraceUntil = past
		}
		return true
	}); err != nil {
		t.Fatalf("updateBarrierMeta: %v", err)
	}
}

// =============================================================================
// ListCredentials
// =============================================================================

func TestListCredentials_ManualEmpty(t *testing.T) {
	svc := newManualService(t)
	names, err := svc.ListCredentials(context.Background())
	if err != nil {
		t.Fatalf("ListCredentials: %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("expected empty list; got %v", names)
	}
}

func TestListCredentials_ManualSorted(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	for _, name := range []string{"zeta", "alpha", "mu"} {
		if err := svc.StoreCredential(ctx, name, []byte("v")); err != nil {
			t.Fatalf("StoreCredential(%q): %v", name, err)
		}
	}
	names, err := svc.ListCredentials(ctx)
	if err != nil {
		t.Fatalf("ListCredentials: %v", err)
	}
	want := []string{"alpha", "mu", "zeta"}
	if len(names) != len(want) {
		t.Fatalf("len = %d, want %d", len(names), len(want))
	}
	for i, n := range want {
		if names[i] != n {
			t.Fatalf("names[%d] = %q, want %q", i, names[i], n)
		}
	}
}

func TestListCredentials_InvalidStrategy(t *testing.T) {
	svc := newManualService(t)
	svc.strategy = "bogus"
	_, err := svc.ListCredentials(context.Background())
	if !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("err = %v, want ErrInvalidStrategy", err)
	}
}

// =============================================================================
// RotateCredential
// =============================================================================

func TestRotateCredential_FirstWriteIsVersion1(t *testing.T) {
	svc := newManualService(t)
	res, err := svc.RotateCredential(context.Background(), "k", RotateOptions{NewValue: []byte("v1")})
	if err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	if res.PreviousVersion != 0 {
		t.Fatalf("PreviousVersion = %d, want 0", res.PreviousVersion)
	}
	if res.NewVersion != 1 {
		t.Fatalf("NewVersion = %d, want 1", res.NewVersion)
	}
	if !res.GraceUntil.IsZero() {
		t.Fatalf("GraceUntil should be zero when no previous version existed")
	}
}

func TestRotateCredential_SubsequentRotationIncrementsVersion(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	res, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Minute,
	})
	if err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	if res.PreviousVersion != 1 {
		t.Fatalf("PreviousVersion = %d, want 1", res.PreviousVersion)
	}
	if res.NewVersion != 2 {
		t.Fatalf("NewVersion = %d, want 2", res.NewVersion)
	}
	if res.GraceUntil.IsZero() {
		t.Fatalf("GraceUntil must be set when GracePeriod > 0")
	}
	current, err := svc.retrieveBytes(ctx, "k")
	if err != nil {
		t.Fatalf("RetrieveCredential: %v", err)
	}
	if string(current) != "new" {
		t.Fatalf("current = %q, want %q", current, "new")
	}
}

func TestRotateCredential_ZeroGraceWipesPrevious(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	res, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("new")})
	if err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	if res.NewVersion != 2 {
		t.Fatalf("NewVersion = %d, want 2", res.NewVersion)
	}
	if _, err := svc.retrieveVersionBytes(ctx, "k", 1); !errors.Is(err, ErrVersionNotFound) && !errors.Is(err, ErrVersionExpired) {
		t.Fatalf("RetrieveCredentialVersion(v1) after zero-grace rotation must refuse; got %v", err)
	}
}

// TestRotateCredential_FailedSealKeepsPrevious covers #2071: a manual
// rotation whose new value cannot be sealed (here through a cancelled
// context, which secure.NewSecret refuses) must leave the credential at its
// previous value with its version, history and grace versions unchanged, on
// both the no-grace and the grace-period path.
func TestRotateCredential_FailedSealKeepsPrevious(t *testing.T) {
	for _, grace := range []time.Duration{0, time.Hour} {
		t.Run(fmt.Sprintf("grace=%s", grace), func(t *testing.T) {
			svc := newManualService(t)
			ctx := context.Background()
			if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
				t.Fatalf("StoreCredential: %v", err)
			}
			// One successful rotation so the credential has tracked
			// metadata, a history entry and a graced version.
			if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
				t.Fatalf("Rotate to v2: %v", err)
			}
			before, err := svc.ListCredentialVersions(ctx, "k")
			if err != nil {
				t.Fatalf("ListCredentialVersions: %v", err)
			}

			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			if _, err := svc.rotateManual(cancelled, "k", RotateOptions{NewValue: []byte("v3"), GracePeriod: grace}); err == nil {
				t.Fatal("rotateManual with a cancelled context: want a seal error, got nil")
			}

			current, err := svc.retrieveBytes(ctx, "k")
			if err != nil {
				t.Fatalf("retrieve after failed rotation: %v", err)
			}
			if string(current) != "v2" {
				t.Fatalf("current = %q, want %q", current, "v2")
			}
			if got := svc.manualMeta["k"].CurrentVersion; got != 2 {
				t.Fatalf("CurrentVersion = %d, want 2", got)
			}
			if got := len(svc.manualMeta["k"].History); got != 1 {
				t.Fatalf("len(History) = %d, want 1", got)
			}
			if _, ok := svc.manualVersions["k"][2]; ok {
				t.Fatal("failed rotation moved v2 into a grace slot")
			}
			after, err := svc.ListCredentialVersions(ctx, "k")
			if err != nil {
				t.Fatalf("ListCredentialVersions: %v", err)
			}
			if len(after) != len(before) {
				t.Fatalf("versions = %+v, want %+v", after, before)
			}
			old, err := svc.retrieveVersionBytes(ctx, "k", 1)
			if err != nil || string(old) != "v1" {
				t.Fatalf("graced v1 = %q, %v; want %q", old, err, "v1")
			}
		})
	}
}

func TestRotateCredential_NegativeGracePeriodRejected(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.RotateCredential(context.Background(), "k", RotateOptions{
		NewValue:    []byte("v"),
		GracePeriod: -time.Second,
	})
	if !errors.Is(err, ErrInvalidGracePeriod) {
		t.Fatalf("err = %v, want ErrInvalidGracePeriod", err)
	}
}

func TestRotateCredential_EmptyValueRejected(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.RotateCredential(context.Background(), "k", RotateOptions{NewValue: nil})
	if !errors.Is(err, ErrEmptyCredentialValue) {
		t.Fatalf("err = %v, want ErrEmptyCredentialValue", err)
	}
}

func TestRotateCredential_EmptyNameRejected(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.RotateCredential(context.Background(), " ", RotateOptions{NewValue: []byte("v")})
	if !errors.Is(err, ErrEmptyCredentialName) {
		t.Fatalf("err = %v, want ErrEmptyCredentialName", err)
	}
}

func TestRotateCredential_InvalidStrategy(t *testing.T) {
	svc := newManualService(t)
	svc.strategy = "bogus"
	_, err := svc.RotateCredential(context.Background(), "k", RotateOptions{NewValue: []byte("v")})
	if !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("err = %v, want ErrInvalidStrategy", err)
	}
}

// =============================================================================
// RetrieveCredentialVersion
// =============================================================================

func TestRetrieveCredentialVersion_Zero_AliasesCurrent(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	got, err := svc.retrieveVersionBytes(ctx, "k", 0)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(0): %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("got %q, want %q", got, "v")
	}
}

func TestRetrieveCredentialVersion_GracedVersionRetrievable(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	got, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(v1) during grace: %v", err)
	}
	if string(got) != "old" {
		t.Fatalf("graced v1 = %q, want %q", got, "old")
	}
}

func TestRetrieveCredentialVersion_ExpiredGraceRejected(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	expireGrace(svc, "k")
	_, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if !errors.Is(err, ErrVersionExpired) {
		t.Fatalf("err = %v, want ErrVersionExpired", err)
	}
}

func TestRetrieveCredentialVersion_NonExistentVersion(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	_, err := svc.retrieveVersionBytes(ctx, "k", 42)
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("err = %v, want ErrVersionNotFound", err)
	}
}

func TestRetrieveCredentialVersion_LegacyNoMetaV1Returns(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("legacy")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	got, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(legacy v1): %v", err)
	}
	if string(got) != "legacy" {
		t.Fatalf("legacy v1 = %q, want %q", got, "legacy")
	}
}

func TestRetrieveCredentialVersion_LegacyMissingNameReturnsNotFound(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.retrieveVersionBytes(context.Background(), "absent", 1)
	if !errors.Is(err, ErrCredentialNotFound) {
		t.Fatalf("err = %v, want ErrCredentialNotFound", err)
	}
}

func TestRetrieveCredentialVersion_LegacyNoMetaNonV1Rejected(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("legacy")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	_, err := svc.retrieveVersionBytes(ctx, "k", 7)
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("err = %v, want ErrVersionNotFound", err)
	}
}

func TestRetrieveCredentialVersion_CurrentMissingValue(t *testing.T) {
	// Edge case: meta says CurrentVersion = X but manualCreds entry is gone
	// (cannot happen under normal API use but the code guards for it).
	svc := newManualService(t)
	svc.ensureManualVersionStore()
	svc.manualMeta["k"] = &credentialMeta{CurrentVersion: 1}
	_, err := svc.retrieveVersionBytes(context.Background(), "k", 1)
	if !errors.Is(err, ErrCredentialNotFound) {
		t.Fatalf("err = %v, want ErrCredentialNotFound", err)
	}
}

func TestRetrieveCredentialVersion_HistoryWithoutStoredBytes(t *testing.T) {
	// Force a state where meta.History references a version but the value
	// store has dropped it (e.g. partial GC). Verifier must return
	// ErrVersionExpired.
	svc := newManualService(t)
	svc.ensureManualVersionStore()
	curSec, err := newSecretCopy(context.Background(), []byte("current"))
	if err != nil {
		t.Fatalf("newSecretCopy: %v", err)
	}
	svc.manualCreds["k"] = curSec
	svc.manualMeta["k"] = &credentialMeta{
		CurrentVersion: 2,
		History: []credentialMetaEntry{{
			Version:    1,
			GraceUntil: time.Now().Add(time.Hour),
		}},
	}
	_, err = svc.retrieveVersionBytes(context.Background(), "k", 1)
	if !errors.Is(err, ErrVersionExpired) {
		t.Fatalf("err = %v, want ErrVersionExpired", err)
	}
}

func TestRetrieveCredentialVersion_EmptyName(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.retrieveVersionBytes(context.Background(), "", 1)
	if !errors.Is(err, ErrEmptyCredentialName) {
		t.Fatalf("err = %v, want ErrEmptyCredentialName", err)
	}
}

func TestRetrieveCredentialVersion_InvalidStrategy(t *testing.T) {
	svc := newManualService(t)
	svc.strategy = "bogus"
	_, err := svc.retrieveVersionBytes(context.Background(), "k", 1)
	if !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("err = %v, want ErrInvalidStrategy", err)
	}
}

// =============================================================================
// ListCredentialVersions
// =============================================================================

func TestListCredentialVersions_LegacyUntrackedReturnsV1Only(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 1 || vs[0].Version != 1 || !vs[0].IsCurrent {
		t.Fatalf("vs = %+v, want one v1 marked current", vs)
	}
}

func TestListCredentialVersions_RotationsAddHistory(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("Rotate to v2: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v3"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("Rotate to v3: %v", err)
	}
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 3 {
		t.Fatalf("len(vs) = %d, want 3 (v1+v2 grace, v3 current)", len(vs))
	}
	currents := 0
	for _, v := range vs {
		if v.IsCurrent {
			currents++
			if v.Version != 3 {
				t.Fatalf("current version = %d, want 3", v.Version)
			}
		}
		if v.Value != nil {
			t.Fatalf("ListCredentialVersions must NOT return values; got %v", v.Value)
		}
	}
	if currents != 1 {
		t.Fatalf("currents = %d, want exactly 1", currents)
	}
}

func TestListCredentialVersions_MissingNameReturnsNotFound(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.ListCredentialVersions(context.Background(), "absent")
	if !errors.Is(err, ErrCredentialNotFound) {
		t.Fatalf("err = %v, want ErrCredentialNotFound", err)
	}
}

func TestListCredentialVersions_EmptyName(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.ListCredentialVersions(context.Background(), " ")
	if !errors.Is(err, ErrEmptyCredentialName) {
		t.Fatalf("err = %v, want ErrEmptyCredentialName", err)
	}
}

func TestListCredentialVersions_ExpiredGraceFiltered(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	expireGrace(svc, "k")
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 1 {
		t.Fatalf("len(vs) = %d, want 1 (only current after expired grace filtered)", len(vs))
	}
}

func TestListCredentialVersions_InvalidStrategy(t *testing.T) {
	svc := newManualService(t)
	svc.strategy = "bogus"
	_, err := svc.ListCredentialVersions(context.Background(), "k")
	if !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("err = %v, want ErrInvalidStrategy", err)
	}
}

// =============================================================================
// GCExpiredVersions
// =============================================================================

func TestGCExpiredVersions_ReapsExpiredOnly(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	// First rotation: short grace that we expire synchronously.
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("Rotate to v2: %v", err)
	}
	expireGrace(svc, "k")
	// Second rotation: long grace that should NOT be GC'd.
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v3"), GracePeriod: time.Hour}); err != nil {
		t.Fatalf("Rotate to v3: %v", err)
	}

	reaped, err := svc.GCExpiredVersions(ctx, "k")
	if err != nil {
		t.Fatalf("GCExpiredVersions: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped = %d, want 1", reaped)
	}

	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 2 {
		t.Fatalf("len(vs) = %d after GC, want 2 (v3 current + v2 still grace)", len(vs))
	}
}

func TestGCExpiredVersions_NoopWhenNothingExpired(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	reaped, err := svc.GCExpiredVersions(ctx, "k")
	if err != nil {
		t.Fatalf("GCExpiredVersions: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0", reaped)
	}
}

func TestGCExpiredVersions_LegacyNoMetaNoop(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("legacy")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	reaped, err := svc.GCExpiredVersions(ctx, "k")
	if err != nil {
		t.Fatalf("GCExpiredVersions: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0", reaped)
	}
}

func TestGCExpiredVersions_EmptyName(t *testing.T) {
	svc := newManualService(t)
	_, err := svc.GCExpiredVersions(context.Background(), "")
	if !errors.Is(err, ErrEmptyCredentialName) {
		t.Fatalf("err = %v, want ErrEmptyCredentialName", err)
	}
}

func TestGCExpiredVersions_InvalidStrategy(t *testing.T) {
	svc := newManualService(t)
	svc.strategy = "bogus"
	_, err := svc.GCExpiredVersions(context.Background(), "k")
	if !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("err = %v, want ErrInvalidStrategy", err)
	}
}

// =============================================================================
// Cross-version isolation
// =============================================================================

func TestRotateThenRetrieveRoundtrip_PreservesValues(t *testing.T) {
	svc := newManualService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	for i := 2; i <= 5; i++ {
		val := []byte{byte('v'), byte('0' + i)}
		if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
			NewValue:    val,
			GracePeriod: time.Hour,
		}); err != nil {
			t.Fatalf("Rotate to v%d: %v", i, err)
		}
	}
	for i := 1; i <= 5; i++ {
		want := []byte{byte('v'), byte('0' + i)}
		// v1 was stored, not rotated-with-grace. It's the original
		// untracked value at credentials/k; the first rotation
		// promoted it to v1 with a grace window. So it's retrievable.
		got, err := svc.retrieveVersionBytes(ctx, "k", uint64(i))
		if err != nil {
			t.Fatalf("RetrieveCredentialVersion(v%d): %v", i, err)
		}
		if string(got) != string(want) {
			t.Fatalf("v%d = %q, want %q", i, got, want)
		}
	}
}

// =============================================================================
// Barrier strategy
// =============================================================================

func TestListCredentials_BarrierEmpty(t *testing.T) {
	svc := newBarrierService(t)
	names, err := svc.ListCredentials(context.Background())
	if err != nil {
		t.Fatalf("ListCredentials: %v", err)
	}
	if len(names) != 0 {
		t.Fatalf("expected empty list; got %v", names)
	}
}

func TestListCredentials_BarrierFiltersMetadataSidecars(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "alpha", []byte("a")); err != nil {
		t.Fatalf("StoreCredential alpha: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "alpha", RotateOptions{
		NewValue:    []byte("a2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate alpha: %v", err)
	}
	if err := svc.StoreCredential(ctx, "beta", []byte("b")); err != nil {
		t.Fatalf("StoreCredential beta: %v", err)
	}

	names, err := svc.ListCredentials(ctx)
	if err != nil {
		t.Fatalf("ListCredentials: %v", err)
	}
	want := []string{"alpha", "beta"}
	if len(names) != len(want) {
		t.Fatalf("names = %v, want %v (sidecars must be hidden)", names, want)
	}
	for i, n := range want {
		if names[i] != n {
			t.Fatalf("names[%d] = %q, want %q", i, names[i], n)
		}
	}
}

func TestRotateCredential_Barrier_FirstWriteIsVersion1(t *testing.T) {
	svc := newBarrierService(t)
	res, err := svc.RotateCredential(context.Background(), "k", RotateOptions{NewValue: []byte("v1")})
	if err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	if res.PreviousVersion != 0 || res.NewVersion != 1 {
		t.Fatalf("res = %+v, want PreviousVersion=0 NewVersion=1", res)
	}
}

func TestRotateCredential_Barrier_LegacyPromotion(t *testing.T) {
	// Pre-populate the barrier with an untracked credential (no meta).
	svc := newBarrierService(t)
	ctx := context.Background()
	seedUntrackedBarrier(t, svc, "k", "legacy", nil)
	res, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("rotated"),
		GracePeriod: time.Hour,
	})
	if err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	if res.PreviousVersion != 1 || res.NewVersion != 2 {
		t.Fatalf("res = %+v, want PreviousVersion=1 NewVersion=2", res)
	}
	// Old value retrievable via v1 during grace.
	got, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(v1): %v", err)
	}
	if string(got) != "legacy" {
		t.Fatalf("v1 = %q, want %q", got, "legacy")
	}
}

func TestRotateCredential_Barrier_ZeroGraceWipesPrevious(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("new")}); err != nil {
		t.Fatalf("RotateCredential: %v", err)
	}
	_, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("err = %v, want ErrVersionNotFound (no history was kept)", err)
	}
}

func TestRetrieveCredentialVersion_Barrier_Zero_AliasesCurrent(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	got, err := svc.retrieveVersionBytes(ctx, "k", 0)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(0): %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("got %q, want %q", got, "v")
	}
}

func TestRetrieveCredentialVersion_Barrier_CurrentVersionMatch(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	got, err := svc.retrieveVersionBytes(ctx, "k", 2)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(v2): %v", err)
	}
	if string(got) != "v2" {
		t.Fatalf("v2 = %q, want %q", got, "v2")
	}
}

func TestRetrieveCredentialVersion_Barrier_LegacyV1(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	seedUntrackedBarrier(t, svc, "k", "legacy", nil)
	got, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if err != nil {
		t.Fatalf("RetrieveCredentialVersion(legacy v1): %v", err)
	}
	if string(got) != "legacy" {
		t.Fatalf("legacy v1 = %q, want %q", got, "legacy")
	}
}

func TestRetrieveCredentialVersion_Barrier_LegacyMissing(t *testing.T) {
	svc := newBarrierService(t)
	_, err := svc.retrieveVersionBytes(context.Background(), "absent", 1)
	if !errors.Is(err, ErrCredentialNotFound) {
		t.Fatalf("err = %v, want ErrCredentialNotFound", err)
	}
}

func TestRetrieveCredentialVersion_Barrier_LegacyNonV1Rejected(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	seedUntrackedBarrier(t, svc, "k", "legacy", nil)
	_, err := svc.retrieveVersionBytes(ctx, "k", 7)
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("err = %v, want ErrVersionNotFound", err)
	}
}

func TestRetrieveCredentialVersion_Barrier_ExpiredGrace(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	expireBarrierGrace(t, svc, "k")
	_, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if !errors.Is(err, ErrVersionExpired) {
		t.Fatalf("err = %v, want ErrVersionExpired", err)
	}
}

func TestRetrieveCredentialVersion_Barrier_GraceVersionNotFoundInStore(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("old")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("new"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	// Manually delete the version key while leaving meta intact.
	if err := svc.store.Delete(ctx, versionKey("k", 1)); err != nil {
		t.Fatalf("barrier.Delete: %v", err)
	}
	_, err := svc.retrieveVersionBytes(ctx, "k", 1)
	if !errors.Is(err, ErrVersionExpired) {
		t.Fatalf("err = %v, want ErrVersionExpired", err)
	}
}

func TestRetrieveCredentialVersion_Barrier_VersionNotInHistory(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	_, err := svc.retrieveVersionBytes(ctx, "k", 99)
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("err = %v, want ErrVersionNotFound", err)
	}
}

func TestListCredentialVersions_Barrier_NotFound(t *testing.T) {
	svc := newBarrierService(t)
	_, err := svc.ListCredentialVersions(context.Background(), "absent")
	if !errors.Is(err, ErrCredentialNotFound) {
		t.Fatalf("err = %v, want ErrCredentialNotFound", err)
	}
}

func TestListCredentialVersions_Barrier_Legacy(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	seedUntrackedBarrier(t, svc, "k", "legacy", nil)
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 1 || vs[0].Version != 1 || !vs[0].IsCurrent {
		t.Fatalf("vs = %+v, want one v1 marked current", vs)
	}
}

func TestListCredentialVersions_Barrier_WithHistory(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v3"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate v3: %v", err)
	}
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 3 {
		t.Fatalf("len(vs) = %d, want 3 (v1+v2 grace, v3 current)", len(vs))
	}
}

func TestListCredentialVersions_Barrier_ExpiredFiltered(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	expireBarrierGrace(t, svc, "k")
	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 1 {
		t.Fatalf("len(vs) = %d, want 1 (only current after expired grace filtered)", len(vs))
	}
}

func TestGCExpiredVersions_Barrier_ReapsExpiredOnly(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v2"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate v2: %v", err)
	}
	expireBarrierGrace(t, svc, "k")
	if _, err := svc.RotateCredential(ctx, "k", RotateOptions{
		NewValue:    []byte("v3"),
		GracePeriod: time.Hour,
	}); err != nil {
		t.Fatalf("Rotate v3: %v", err)
	}

	reaped, err := svc.GCExpiredVersions(ctx, "k")
	if err != nil {
		t.Fatalf("GCExpiredVersions: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("reaped = %d, want 1", reaped)
	}

	vs, err := svc.ListCredentialVersions(ctx, "k")
	if err != nil {
		t.Fatalf("ListCredentialVersions: %v", err)
	}
	if len(vs) != 2 {
		t.Fatalf("len(vs) = %d after GC, want 2 (v3 current + v2 still grace)", len(vs))
	}
}

func TestGCExpiredVersions_Barrier_NoopFresh(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.StoreCredential(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("StoreCredential: %v", err)
	}
	reaped, err := svc.GCExpiredVersions(ctx, "k")
	if err != nil {
		t.Fatalf("GCExpiredVersions: %v", err)
	}
	if reaped != 0 {
		t.Fatalf("reaped = %d, want 0", reaped)
	}
}

// =============================================================================
// Storage layout helpers
// =============================================================================

func TestVersionKey_Format(t *testing.T) {
	got := versionKey("my-cred", 42)
	// bXktY3JlZA is "my-cred" in unpadded URL-safe base64.
	want := "__sys:credential-versions/bXktY3JlZA/42"
	if got != want {
		t.Fatalf("versionKey = %q, want %q", got, want)
	}
}

func TestMetaKey_Format(t *testing.T) {
	got := metaKey("my-cred")
	want := "__sys:credential-meta/my-cred"
	if got != want {
		t.Fatalf("metaKey = %q, want %q", got, want)
	}
}

func TestLoadBarrierMeta_MissingReturnsZero(t *testing.T) {
	svc := newBarrierService(t)
	meta, err := svc.loadBarrierMeta(context.Background(), "missing")
	if err != nil {
		t.Fatalf("loadBarrierMeta: %v", err)
	}
	if meta.CurrentVersion != 0 || len(meta.History) != 0 {
		t.Fatalf("meta = %+v, want zero-valued", meta)
	}
}

func TestLoadBarrierMeta_CorruptedJSONRejected(t *testing.T) {
	svc := newBarrierService(t)
	ctx := context.Background()
	if err := svc.store.Put(ctx, metaKey("k"), []byte("not-json")); err != nil {
		t.Fatalf("barrier.Put: %v", err)
	}
	_, err := svc.loadBarrierMeta(ctx, "k")
	if err == nil {
		t.Fatalf("loadBarrierMeta: expected decode error, got nil")
	}
}

func TestLoadBarrierCurrent_Missing(t *testing.T) {
	svc := newBarrierService(t)
	value, exists, err := svc.loadBarrierCurrent(context.Background(), "absent")
	if err != nil {
		t.Fatalf("loadBarrierCurrent: %v", err)
	}
	if exists {
		t.Fatal("loadBarrierCurrent reported missing key as existing")
	}
	if value != nil {
		t.Fatalf("value = %v, want nil", value)
	}
}

// TestStoreCredential_RaisesTheVersionAndKeepsNoCopy proves a plain store
// over an existing value makes it the next version and keeps no copy of the
// value it replaces, so a version number never names two values, under both
// strategies (docs/SPEC.md, row credential-expected-version).
func TestStoreCredential_RaisesTheVersionAndKeepsNoCopy(t *testing.T) {
	strategies := []struct {
		name string
		new  func(*testing.T) *CredentialService
	}{
		{StrategyBarrier, newBarrierService},
		{StrategyManual, newManualService},
	}
	for _, st := range strategies {
		t.Run(st.name, func(t *testing.T) {
			ctx := t.Context()
			svc := st.new(t)

			if err := svc.StoreCredential(ctx, "k", []byte("first")); err != nil {
				t.Fatalf("first store: %v", err)
			}
			requireStoredVersion(t, svc, "k", 0, "first", 1)
			if err := svc.StoreCredential(ctx, "k", []byte("second")); err != nil {
				t.Fatalf("second store: %v", err)
			}
			requireStoredVersion(t, svc, "k", 0, "second", 2)
			requireStoredVersion(t, svc, "k", 2, "second", 2)
			if _, err := svc.ReadCredential(ctx, "k", 1); !errors.Is(err, ErrVersionNotFound) {
				t.Fatalf("read of the replaced version 1 = %v; want ErrVersionNotFound: the store keeps no copy", err)
			}
			requireVersionList(t, svc, "k", 2)

			// A rotation after the store takes the version after the
			// store's.
			res, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("rotated"), GracePeriod: time.Hour})
			if err != nil {
				t.Fatalf("RotateCredential: %v", err)
			}
			if res.PreviousVersion != 2 || res.NewVersion != 3 {
				t.Fatalf("rotation after the store = %d -> %d; want 2 -> 3", res.PreviousVersion, res.NewVersion)
			}
			requireStoredVersion(t, svc, "k", 2, "second", 2)
			requireStoredVersion(t, svc, "k", 0, "rotated", 3)

			// Two concurrent first stores leave one current value and one
			// version: the store that lost the race numbers its value after
			// the winner's, and keeps no copy of it.
			values := []string{"left", "right"}
			errs := make(chan error, len(values))
			start := make(chan struct{})
			for _, v := range values {
				go func() {
					<-start
					errs <- svc.StoreCredential(ctx, "race", []byte(v))
				}()
			}
			close(start)
			for range values {
				if err := <-errs; err != nil {
					t.Fatalf("concurrent first store: %v", err)
				}
			}
			versions := requireVersionList(t, svc, "race", 2)
			read, err := svc.ReadCredential(ctx, "race", 0)
			if err != nil {
				t.Fatalf("read after the concurrent stores: %v", err)
			}
			defer read.Value.Destroy()
			var got string
			if err := read.Value.WithBytes(func(b []byte) error {
				got = string(b)
				return nil
			}); err != nil {
				t.Fatalf("open read: %v", err)
			}
			if got != values[0] && got != values[1] {
				t.Fatalf("current value after the concurrent stores = %q; want one of %q", got, values)
			}
			if read.Version != versions[0].Version {
				t.Fatalf("current read reports version %d; listed %d", read.Version, versions[0].Version)
			}
		})
	}
}

// TestStoreCredential_OverADestroyedCurrentVersionRaisesOnce proves a value
// stored over a destroyed current version takes the next number once: the
// destroyed number stays destroyed and none is skipped.
func TestStoreCredential_OverADestroyedCurrentVersionRaisesOnce(t *testing.T) {
	ctx := t.Context()
	svc := newBarrierService(t)
	for _, v := range []string{"first", "second"} {
		if err := svc.StoreCredential(ctx, "k", []byte(v)); err != nil {
			t.Fatalf("store %s: %v", v, err)
		}
	}
	if err := svc.DestroyCredentialVersions(ctx, "k", 2); err != nil {
		t.Fatalf("DestroyCredentialVersions: %v", err)
	}
	if err := svc.StoreCredential(ctx, "k", []byte("third")); err != nil {
		t.Fatalf("store over the destroyed version: %v", err)
	}
	requireStoredVersion(t, svc, "k", 0, "third", 3)
	if _, err := svc.ReadCredential(ctx, "k", 2); !errors.Is(err, ErrVersionDestroyed) {
		t.Fatalf("read of the destroyed version = %v; want ErrVersionDestroyed", err)
	}
}

// TestRetrieveCredentialVersion_Barrier_StoreBetweenRecordAndValue proves a
// version read refuses the value a store wrote between the read of the
// record and the read of the value: the store raised the version and kept
// no copy, so version 1 is gone, and the value now current is version 2's.
func TestRetrieveCredentialVersion_Barrier_StoreBetweenRecordAndValue(t *testing.T) {
	ctx := t.Context()
	svc, backend := newFaultBarrierService(t)
	if err := svc.StoreCredential(ctx, "k", []byte("first")); err != nil {
		t.Fatalf("first store: %v", err)
	}
	fired := false
	backend.onGet = func(_ context.Context, key string) {
		if fired || !strings.HasSuffix(key, metaKey("k")) {
			return
		}
		fired = true
		if err := svc.StoreCredential(ctx, "k", []byte("second")); err != nil {
			t.Errorf("store between the reads: %v", err)
		}
	}
	buf, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", 1)
	if err == nil {
		defer buf.Destroy()
		var got string
		_ = buf.WithBytes(func(b []byte) error {
			got = string(b)
			return nil
		})
		t.Fatalf("version 1 read after a store = %q; want ErrVersionNotFound", got)
	}
	if !errors.Is(err, ErrVersionNotFound) {
		t.Fatalf("version 1 read after a store = %v; want ErrVersionNotFound", err)
	}
	if !fired {
		t.Fatal("the store between the reads never ran")
	}
}

// TestReadCredential_VersionNamesTheValueUnderConcurrentStores proves every
// read returns a value with its own version while plain stores raise the
// version beside it, under both strategies, for the current read and for
// a read by version. The stores run until both kinds of read have returned
// a value, however many reads are refused as contended before that. The
// barrier strategy reads the record and the value apart, so one more read by
// version is held between the two until a store lands there: chance alone
// puts a store there too rarely to prove the read checks for it.
func TestReadCredential_VersionNamesTheValueUnderConcurrentStores(t *testing.T) {
	strategies := []struct {
		name string
		new  func(*testing.T) (*CredentialService, *faultBackend)
	}{
		{StrategyBarrier, newFaultBarrierService},
		{StrategyManual, func(t *testing.T) (*CredentialService, *faultBackend) { return newManualService(t), nil }},
	}
	// betweenReads is the context key of the function a held read runs once
	// it has read the record.
	type betweenReads struct{}
	const (
		minStores = 200
		timeLimit = time.Minute
	)
	for _, st := range strategies {
		t.Run(st.name, func(t *testing.T) {
			ctx := t.Context()
			svc, backend := st.new(t)
			if backend != nil {
				backend.onGet = func(ctx context.Context, key string) {
					if f, ok := ctx.Value(betweenReads{}).(func()); ok && strings.HasSuffix(key, metaKey("k")) {
						f()
					}
				}
			}
			if err := svc.StoreCredential(ctx, "k", []byte("v1")); err != nil {
				t.Fatalf("first store: %v", err)
			}
			var stored atomic.Uint64
			stored.Store(1)
			var storing sync.Mutex // held for each store and its count
			landedStore := make(chan struct{}, 1)
			var stop atomic.Bool
			var storeErr error // written before done is closed, read after
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := uint64(2); !stop.Load() && storeErr == nil; i++ {
					storing.Lock()
					storeErr = svc.StoreCredential(ctx, "k", fmt.Appendf(nil, "v%d", i))
					if storeErr == nil {
						stored.Store(i)
						select {
						case landedStore <- struct{}{}:
						default: // an earlier store's signal is still there
						}
					}
					storing.Unlock()
				}
			}()
			defer func() {
				stop.Store(true)
				<-done
				if storeErr != nil {
					t.Errorf("store: %v", storeErr)
				}
			}()
			valueOf := func(buf *secure.Buffer) string {
				defer buf.Destroy()
				var got string
				if err := buf.WithBytes(func(b []byte) error {
					got = string(b)
					return nil
				}); err != nil {
					t.Fatalf("open read: %v", err)
				}
				return got
			}
			// A read may refuse as contended while the stores run: it then
			// returns no value, which pairs nothing.
			readVersion := func(ctx context.Context, v uint64) (returned bool) {
				buf, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", v)
				if errors.Is(err, ErrVersionNotFound) || errors.Is(err, ErrRotationMetaContended) {
					return false
				}
				if err != nil {
					t.Fatalf("read of version %d: %v", v, err)
				}
				if got, want := valueOf(buf), fmt.Sprintf("v%d", v); got != want {
					t.Fatalf("read of version %d = %q; want %q", v, got, want)
				}
				return true
			}
			var currentReads, versionReads int
			deadline := time.Now().Add(timeLimit)
			for stored.Load() < minStores || currentReads == 0 || versionReads == 0 {
				select {
				case <-done:
					return // a store failed; the deferred check reports it
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("%d current and %d version reads returned a value beside %d stores in %s; want some of each and at least %d stores",
						currentReads, versionReads, stored.Load(), timeLimit, minStores)
				}
				read, err := svc.ReadCredential(ctx, "k", 0)
				switch {
				case errors.Is(err, ErrRotationMetaContended):
					continue
				case err != nil:
					t.Fatalf("current read: %v", err)
				}
				currentReads++
				if got, want := valueOf(read.Value), fmt.Sprintf("v%d", read.Version); got != want {
					t.Fatalf("current read = %q at version %d; want %q", got, read.Version, want)
				}
				if readVersion(ctx, stored.Load()) {
					versionReads++
				}
			}
			if backend == nil {
				return
			}
			// No store runs from here until the held read has the record, so
			// the record names v and the next store replaces v's value.
			storing.Lock()
			release := sync.OnceFunc(storing.Unlock)
			defer release()
			v := stored.Load()
			select {
			case <-landedStore: // from a store up to v
			default:
			}
			landed := false
			deadline = time.Now().Add(timeLimit)
			readVersion(context.WithValue(ctx, betweenReads{}, func() {
				release()
				if landed {
					return
				}
				select {
				case <-landedStore:
				case <-done: // a store failed; the deferred check reports it
				case <-time.After(time.Until(deadline)):
				}
				landed = stored.Load() > v
			}), v)
			if !landed {
				t.Fatalf("no store landed inside the held read of version %d", v)
			}
		})
	}
}

// seedUntrackedBarrier writes name's value as a store before version
// tracking left it: the value alone, or with meta, a metadata record of
// version 0, when meta is not nil. A store today writes a version 1
// record, so a test of the pre-upgrade state seeds it here.
func seedUntrackedBarrier(t *testing.T, svc *CredentialService, name, value string, meta *credentialMeta) {
	t.Helper()
	ctx := t.Context()
	if err := svc.store.Put(ctx, credentialPrefix+name, []byte(value)); err != nil {
		t.Fatalf("seed value: %v", err)
	}
	if meta != nil {
		if meta.CurrentVersion != 0 {
			t.Fatalf("seed meta at version %d; an untracked record is at 0", meta.CurrentVersion)
		}
		raw, err := json.Marshal(meta)
		if err != nil {
			t.Fatalf("encode seed meta: %v", err)
		}
		if err := svc.store.Put(ctx, metaKey(name), raw); err != nil {
			t.Fatalf("seed meta: %v", err)
		}
		return
	}
	if _, err := svc.store.Get(ctx, metaKey(name)); !errors.Is(err, seal.ErrSecretNotFound) {
		t.Fatalf("seeded %s has a metadata record (%v); want none", name, err)
	}
}

// TestStoreCredential_OverAPreUpgradeValueRaisesToTwo proves a plain store
// over a value written before version tracking, with no metadata record or
// with one at version 0, makes it version 2 and keeps no copy of the
// untracked version 1 (docs/SPEC.md, row credential-expected-version).
func TestStoreCredential_OverAPreUpgradeValueRaisesToTwo(t *testing.T) {
	seeds := []struct {
		name string
		meta *credentialMeta
	}{
		{"no record", nil},
		{"record at version 0", &credentialMeta{Metadata: map[string]string{"owner": "ops"}}},
	}
	for _, seed := range seeds {
		t.Run(seed.name, func(t *testing.T) {
			ctx := t.Context()
			svc := newBarrierService(t)
			seedUntrackedBarrier(t, svc, "k", "legacy", seed.meta)
			requireStoredVersion(t, svc, "k", 0, "legacy", 1)
			requireStoredVersion(t, svc, "k", 1, "legacy", 1)

			if err := svc.StoreCredential(ctx, "k", []byte("new")); err != nil {
				t.Fatalf("store over the untracked value: %v", err)
			}
			requireStoredVersion(t, svc, "k", 0, "new", 2)
			requireStoredVersion(t, svc, "k", 2, "new", 2)
			if _, err := svc.ReadCredential(ctx, "k", 1); !errors.Is(err, ErrVersionNotFound) {
				t.Fatalf("read of the untracked version 1 = %v; want ErrVersionNotFound: the store keeps no copy", err)
			}
			if _, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", 1); !errors.Is(err, ErrVersionNotFound) {
				t.Fatalf("version read of the untracked version 1 = %v; want ErrVersionNotFound", err)
			}
			requireVersionList(t, svc, "k", 2)
		})
	}
}

// requireStoredVersion fails unless reading version (0: current) of name
// returns want at wantVersion.
func requireStoredVersion(t *testing.T, svc *CredentialService, name string, version uint64, want string, wantVersion uint64) {
	t.Helper()
	read, err := svc.ReadCredential(t.Context(), name, version)
	if err != nil {
		t.Fatalf("ReadCredential(%s, %d): %v", name, version, err)
	}
	defer read.Value.Destroy()
	var got string
	if err := read.Value.WithBytes(func(b []byte) error {
		got = string(b)
		return nil
	}); err != nil {
		t.Fatalf("open read %s v%d: %v", name, version, err)
	}
	if got != want || read.Version != wantVersion {
		t.Fatalf("ReadCredential(%s, %d) = %q at version %d; want %q at version %d", name, version, got, read.Version, want, wantVersion)
	}
}

// requireVersionList fails unless name lists exactly one version, the
// current one, numbered current.
func requireVersionList(t *testing.T, svc *CredentialService, name string, current uint64) []CredentialVersion {
	t.Helper()
	versions, err := svc.ListCredentialVersions(t.Context(), name)
	if err != nil {
		t.Fatalf("ListCredentialVersions(%s): %v", name, err)
	}
	if len(versions) != 1 || versions[0].Version != current || !versions[0].IsCurrent {
		t.Fatalf("ListCredentialVersions(%s) = %+v; want only the current version %d", name, versions, current)
	}
	return versions
}
