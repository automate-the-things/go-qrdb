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

package seal

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

// TestSoftwareVolumeKeyProvider_NoEncryptionBarrierNamesThePool pins what a
// Lockable pool on a no-encryption node gets since go-enclave v0.13 took the
// root key away from seal strategy none: a *VolumeKeyNoRootKeyError naming
// the pool and the remedy, and through VolumeLifecycle a pool left locked
// with an audited deny, never a silent failure.
func TestSoftwareVolumeKeyProvider_NoEncryptionBarrierNamesThePool(t *testing.T) {
	ctx := context.Background()
	b, _ := newNoneBarrier(t)
	p := &softwareVolumeKeyProvider{system: b}

	_, err := p.VolumeKey(ctx, "node-1", "fast", "fast")
	var noKey *VolumeKeyNoRootKeyError
	if !errors.As(err, &noKey) {
		t.Fatalf("VolumeKey on a none barrier = %v, want *VolumeKeyNoRootKeyError", err)
	}
	if noKey.Pool != "fast" {
		t.Fatalf("error names pool %q, want fast", noKey.Pool)
	}
	for _, want := range []string{"fast", "seal strategy none", "enable encryption"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not say %q", err, want)
		}
	}

	audit := &mockAuditLogger{}
	b.config.AuditLogger = audit
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	logs := &levelCapture{}
	vl := NewVolumeLifecycle(b, "node-1", slog.New(logs))
	if err := vl.Track("fast", &fakeLockable{name: "fast", rec: rec}); err != nil {
		t.Fatalf("Track: %v", err)
	}
	if err := b.Unseal(ctx, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("Lockable saw %v; a none barrier must leave it locked", got)
	}
	denied := false
	for _, e := range audit.Events() {
		if e.Action == "volume_unlock" && e.Outcome == "deny" && e.Details["pool"] == "fast" && e.Details["reason"] == "no_root_key" {
			denied = true
		}
	}
	if !denied {
		t.Fatal("expected an audited deny with reason no_root_key for the Lockable pool on the none barrier")
	}
	warned := false
	for _, msg := range logs.errorRecords() {
		if strings.Contains(msg, "seal strategy none") && strings.Contains(msg, "earlier release") {
			warned = true
		}
	}
	if !warned {
		t.Fatalf("no error-level upgrade warning for the locked pool; error records: %q", logs.errorRecords())
	}
	if err := vl.unlockOne(ctx, "fast"); !errors.As(err, &noKey) {
		t.Fatalf("unlockOne() = %v, want it to wrap *VolumeKeyNoRootKeyError", err)
	}
}

// TestAdoptMigratedRootKey_AuditsTheRecoveryKeyDeletion pins that the
// deletion of recovery keys during an encryption migration is recorded for
// the operator when it happens, so a migration failing after it still leaves
// the record that recovery keys must be generated again.
func TestAdoptMigratedRootKey_AuditsTheRecoveryKeyDeletion(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	src, _ := newNoneBarrier(t)
	audit := &mockAuditLogger{}
	src.config.AuditLogger = audit
	dist := newCaptureDistributor()
	src.SetCeremonyDistributor(dist)
	src.SetHolderVerifier(newTestVerifier())
	dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	if _, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	sib, err := src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("MintKeyedSibling: %v", err)
	}
	defer func() { _ = sib.Close() }()
	if err := src.AdoptMigratedRootKey(ctx, sib); err != nil {
		t.Fatalf("AdoptMigratedRootKey: %v", err)
	}
	deleted := 0
	for _, e := range audit.Events() {
		if e.Action == "recovery_keys_deleted" {
			deleted++
			if e.Details["from"] != string(StrategyNone) || e.Details["to"] != string(StrategyPassphrase) {
				t.Fatalf("recovery_keys_deleted details = %v, want from none to passphrase", e.Details)
			}
		}
	}
	if deleted != 1 {
		t.Fatalf("recovery_keys_deleted events = %d, want 1", deleted)
	}
}

// TestAdoptMigratedRootKey_KeepsRecoveryKeysWhenTheRootKeyStays pins that
// the deletion is limited to a changed root key: adopting a target that
// carries the source's own root key keeps the recovery keys, which still
// open it, and records no deletion.
func TestAdoptMigratedRootKey_KeepsRecoveryKeysWhenTheRootKeyStays(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	src, creds, audit := newUnsealedTestBarrier(t)
	if err := src.Unseal(ctx, creds); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	dist := newCaptureDistributor()
	src.SetCeremonyDistributor(dist)
	src.SetHolderVerifier(newTestVerifier())
	dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	res, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
	if err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	if res.NoEncryption {
		t.Fatalf("recovery keys on a passphrase barrier marked NoEncryption: %+v", res)
	}
	same, err := src.ReopenKeyed(ctx, testSoftwareStrategy(t), creds)
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	defer func() { _ = same.Close() }()
	if err := src.AdoptMigratedRootKey(ctx, same); err != nil {
		t.Fatalf("AdoptMigratedRootKey: %v", err)
	}
	if has, err := src.HasRecoveryKeys(ctx); err != nil || !has {
		t.Fatalf("HasRecoveryKeys after adopting the same root key = %v, %v; want true", has, err)
	}
	for _, e := range audit.Events() {
		if e.Action == "recovery_keys_deleted" {
			t.Fatalf("recovery keys recorded deleted for an unchanged root key: %+v", e)
		}
	}
}
