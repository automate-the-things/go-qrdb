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

// Tests for the server-owned factor-metadata namespace (go-qrdb#234).
//
// The property under test is not "a key is rejected" but "a caller cannot
// supply the input that an authentication policy trusts". So the assertions
// are: the call fails, the error names the key and the prefix, and -- the one
// that matters most -- NOTHING WAS PERSISTED. A rejection that still wrote the
// record would defeat the whole control while returning an error.
package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

func reservedMetadataFactor(id string, userID uint64, key []byte, md map[string]string) *auth.AuthFactor {
	f := mtlsFactor(id, userID, key)
	f.Metadata = md
	return f
}

// assertReservedRejected checks the error identifies the offending key and the
// reserved prefix, both of which an operator needs to tell a forged claim from
// a naming collision.
func assertReservedRejected(t *testing.T, err error, wantKey string) {
	t.Helper()
	assertPrefixRejected(t, err, wantKey, auth.ReservedMetadataPrefix)
}

// assertPrefixRejected is assertReservedRejected for a key of either
// server-owned namespace.
func assertPrefixRejected(t *testing.T, err error, wantKey, wantPrefix string) {
	t.Helper()
	if err == nil {
		t.Fatal("call succeeded with a server-owned metadata key present")
	}
	var reserved *auth.ReservedMetadataKeyError
	if !errors.As(err, &reserved) {
		t.Fatalf("error = %v (%T), want *auth.ReservedMetadataKeyError", err, err)
	}
	if !errors.Is(err, auth.ErrReservedMetadata) {
		t.Error("error does not satisfy errors.Is(err, auth.ErrReservedMetadata); transports match on the sentinel")
	}
	if reserved.Key != wantKey {
		t.Errorf("error names key %q, want %q", reserved.Key, wantKey)
	}
	if reserved.Prefix != wantPrefix {
		t.Errorf("error names prefix %q, want %q", reserved.Prefix, wantPrefix)
	}
}

// TestAdd_RefusesReservedMetadata covers the keys named in the issue plus the
// case the prefix exists for: a field that does not exist yet.
func TestAdd_RefusesReservedMetadata(t *testing.T) {
	for _, key := range []string{
		"attest_level",
		"attest_aaguid",
		"attest_something_invented_next_quarter",
		"Attest_Level", // case must not be a way around it
		"ATTEST_LEVEL",
	} {
		t.Run(key, func(t *testing.T) {
			svc, kv := newTestUserAuthFactorService(t, nil)
			f := reservedMetadataFactor("f1", 7, []byte("cred-"+key), map[string]string{key: "hardware"})

			err := svc.Add(context.Background(), 7, f)
			assertReservedRejected(t, err, key)

			// The refusal must leave no record. A stored factor carrying the
			// forged claim would defeat the control even though the call
			// returned an error.
			if got, _ := svc.List(context.Background(), 7); len(got) != 0 {
				t.Fatalf("List returned %d factors after a refused Add; nothing may be persisted", len(got))
			}
			if n := len(kv.store); n != 0 {
				t.Fatalf("%d KV entries after a refused Add, want 0", n)
			}
		})
	}
}

// TestRotate_RefusesReservedMetadata: rotation is the other way a caller
// supplies metadata for a factor the server never verified. The pre-existing
// factor must also survive -- a refused rotation that revoked the old factor
// would be a denial of service on top of the forged claim.
func TestRotate_RefusesReservedMetadata(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()

	old := mtlsFactor("old", 7, []byte("cred-old"))
	if err := svc.Add(ctx, 7, old); err != nil {
		t.Fatalf("seed Add: %v", err)
	}

	newFactor := reservedMetadataFactor("new", 7, []byte("cred-new"),
		map[string]string{"attest_level": "hardware"})
	assertReservedRejected(t, svc.Rotate(ctx, "old", newFactor), "attest_level")

	got, err := svc.List(ctx, 7)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 1 || got[0].ID != "old" {
		t.Fatalf("factors after refused Rotate = %d, want the single original", len(got))
	}
	if got[0].RevokedAt != nil {
		t.Fatal("a refused Rotate revoked the existing factor")
	}
}

// TestAdd_AllowsOrdinaryMetadata is the control. The rule must be a namespace,
// not a ban on metadata: the domain type documents vendor / AAGUID / cert
// serial / slot info as legitimate, and a key that merely CONTAINS the prefix
// away from the start is not in the namespace.
func TestAdd_AllowsOrdinaryMetadata(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	f := reservedMetadataFactor("f1", 7, []byte("cred"), map[string]string{
		"vendor":         "yubico",
		"slot":           "9a",
		"public_key_pem": "-----BEGIN PUBLIC KEY-----",
		"self_attest_ok": "no", // contains "attest_", not as a prefix
	})

	if err := svc.Add(context.Background(), 7, f); err != nil {
		t.Fatalf("Add with ordinary metadata: %v", err)
	}
	got, err := svc.List(context.Background(), 7)
	if err != nil || len(got) != 1 {
		t.Fatalf("List = %d factors, %v; want 1, nil", len(got), err)
	}
	if got[0].Metadata["vendor"] != "yubico" {
		t.Errorf("ordinary metadata not persisted: %v", got[0].Metadata)
	}
}

// TestReservedPrefix_Boundary pins exactly where the namespace starts and
// stops, in both directions, because a later refactor can widen or narrow it
// silently.
//
// Note "attestation_root": it is NOT reserved, because "attestation_"[:7] is
// "attesta", not "attest_". The namespace is the literal prefix "attest_" and
// nothing else. That is a real limit and it is stated here rather than left to
// be discovered: a future field named attestation_* would need either the
// "attest_" spelling or a second reserved prefix.
func TestReservedPrefix_Boundary(t *testing.T) {
	reserved := []string{"attest_", "attest_level", "attest_x", "ATTEST_LEVEL", "Attest_Level"}
	allowed := []string{"attest", "attesta", "attestation_root", "self_attest_ok", "vendor", ""}

	for _, k := range reserved {
		if err := auth.ValidateMetadata(map[string]string{k: "x"}); err == nil {
			t.Errorf("key %q is inside the reserved namespace and must be refused", k)
		}
	}
	for _, k := range allowed {
		if err := auth.ValidateMetadata(map[string]string{k: "x"}); err != nil {
			t.Errorf("key %q is outside the reserved namespace and must be allowed; got %v", k, err)
		}
	}
	if err := auth.ValidateMetadata(nil); err != nil {
		t.Errorf("nil metadata must be allowed; got %v", err)
	}
}

// ---------------------------------------------------------------------------
// go-qrdb#342: the server stamps what was proved; the trusted path records it.
// ---------------------------------------------------------------------------

// attestedFactor reads a factor back through every read path and returns its
// metadata, so a test asserts on what is PERSISTED rather than on the value
// the service left in the caller's struct.
func persistedMetadata(t *testing.T, svc UserAuthFactorServicer, factorID string) map[string]string {
	t.Helper()
	got, err := svc.Get(context.Background(), factorID)
	if err != nil {
		t.Fatalf("Get(%s): %v", factorID, err)
	}
	return got.Metadata
}

// TestAdd_StampsUnattested: an ordinary write proved nothing, and the server
// says so rather than leaving the field absent -- absent is what a record
// written before the field existed looks like.
func TestAdd_StampsUnattested(t *testing.T) {
	t.Run("nil metadata", func(t *testing.T) {
		svc, _ := newTestUserAuthFactorService(t, nil)
		if err := svc.Add(context.Background(), 7, mtlsFactor("f1", 7, []byte("cred"))); err != nil {
			t.Fatalf("Add: %v", err)
		}
		md := persistedMetadata(t, svc, "f1")
		if md[auth.MetadataAttestLevel] != string(auth.AttestationLevelNone) {
			t.Errorf("attest_level = %q, want none: %v", md[auth.MetadataAttestLevel], md)
		}
		if _, ok := md[auth.MetadataAttestAAGUID]; ok {
			t.Errorf("attest_aaguid present on an unattested factor: %v", md)
		}
	})

	t.Run("ordinary metadata is kept beside the stamp", func(t *testing.T) {
		svc, _ := newTestUserAuthFactorService(t, nil)
		f := reservedMetadataFactor("f1", 7, []byte("cred"), map[string]string{"vendor": "yubico"})
		if err := svc.Add(context.Background(), 7, f); err != nil {
			t.Fatalf("Add: %v", err)
		}
		md := persistedMetadata(t, svc, "f1")
		if md["vendor"] != "yubico" || md[auth.MetadataAttestLevel] != "none" {
			t.Errorf("metadata = %v, want vendor kept and attest_level=none", md)
		}
	})
}

// TestRotate_StampsUnattested: rotation is a new factor the server never
// verified, so it is stamped none too.
func TestRotate_StampsUnattested(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("cred-old"))); err != nil {
		t.Fatalf("seed Add: %v", err)
	}
	if err := svc.Rotate(ctx, "old", mtlsFactor("new", 7, []byte("cred-new"))); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if md := persistedMetadata(t, svc, "new"); md[auth.MetadataAttestLevel] != "none" {
		t.Errorf("rotated factor attest_level = %q, want none", md[auth.MetadataAttestLevel])
	}
}

// TestRotate_DoesNotInheritAttestation is the downgrade check: a factor the
// ceremony proved hardware, rotated through the ordinary path, comes out
// none. The old record's proof is about the OLD key.
func TestRotate_DoesNotInheritAttestation(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()

	hardware := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware, AAGUID: "ee882879"}
	if err := rec.AddAttested(ctx, 7, fido2Factor("old", 7, []byte("cred-old")), hardware); err != nil {
		t.Fatalf("AddAttested: %v", err)
	}
	if err := svc.Rotate(ctx, "old", fido2Factor("new", 7, []byte("cred-new"))); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	md := persistedMetadata(t, svc, "new")
	if md[auth.MetadataAttestLevel] != "none" {
		t.Errorf("rotated factor inherited attest_level=%q", md[auth.MetadataAttestLevel])
	}
	if _, ok := md[auth.MetadataAttestAAGUID]; ok {
		t.Errorf("rotated factor inherited attest_aaguid: %v", md)
	}
}

// TestAttestationRecorder_ReachableFromTheServicer: the trusted path is
// reached by type assertion on the servicer a host already holds, the same
// way ActiveFactorChecker is.
func TestAttestationRecorder_ReachableFromTheServicer(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	if _, ok := svc.(AttestationRecorder); !ok {
		t.Fatalf("%T does not implement AttestationRecorder", svc)
	}
}

// TestAddAttested_RecordsWhatTheCeremonyProved is the positive half of #342:
// the host that verified the attestation can record it, and every read path
// -- Get, List, and the login resolver's LookupByCredentialKey -- sees it.
func TestAddAttested_RecordsWhatTheCeremonyProved(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()

	f := reservedMetadataFactor("f1", 7, []byte("cred"), map[string]string{"transports": "usb"})
	att := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware, AAGUID: "ee882879721c491397753dfcce97072a"}
	if err := rec.AddAttested(ctx, 7, f, att); err != nil {
		t.Fatalf("AddAttested: %v", err)
	}

	check := func(name string, md map[string]string) {
		t.Helper()
		if md[auth.MetadataAttestLevel] != "hardware" {
			t.Errorf("%s: attest_level = %q, want hardware", name, md[auth.MetadataAttestLevel])
		}
		if md[auth.MetadataAttestAAGUID] != att.AAGUID {
			t.Errorf("%s: attest_aaguid = %q, want %q", name, md[auth.MetadataAttestAAGUID], att.AAGUID)
		}
		if md["transports"] != "usb" {
			t.Errorf("%s: ordinary metadata lost: %v", name, md)
		}
	}
	check("Get", persistedMetadata(t, svc, "f1"))

	listed, err := svc.List(ctx, 7)
	if err != nil || len(listed) != 1 {
		t.Fatalf("List = %d, %v", len(listed), err)
	}
	check("List", listed[0].Metadata)

	byKey, err := svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, []byte("cred"))
	if err != nil {
		t.Fatalf("LookupByCredentialKey: %v", err)
	}
	check("LookupByCredentialKey", byKey.Metadata)
}

// TestAddAttested_SoftwareWithoutModel: a level with no attested model records
// the level and no aaguid key at all.
func TestAddAttested_SoftwareWithoutModel(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	err := rec.AddAttested(context.Background(), 7, mtlsFactor("f1", 7, []byte("cred")),
		auth.VerifiedAttestation{Level: auth.AttestationLevelSoftware})
	if err != nil {
		t.Fatalf("AddAttested: %v", err)
	}
	md := persistedMetadata(t, svc, "f1")
	if md[auth.MetadataAttestLevel] != "software" {
		t.Errorf("attest_level = %q", md[auth.MetadataAttestLevel])
	}
	if _, ok := md[auth.MetadataAttestAAGUID]; ok {
		t.Errorf("attest_aaguid present with no model: %v", md)
	}
}

// TestAddAttested_RefusesCallerSuppliedReservedKeys: the trusted path is not
// a second way to hand the server a map with attest_* in it. The typed
// attestation is the ONLY input, and #234's refusal holds on this path too.
func TestAddAttested_RefusesCallerSuppliedReservedKeys(t *testing.T) {
	svc, kv := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)

	f := reservedMetadataFactor("f1", 7, []byte("cred"), map[string]string{"attest_level": "hardware"})
	err := rec.AddAttested(context.Background(), 7, f, auth.VerifiedAttestation{Level: auth.AttestationLevelHardware})
	assertReservedRejected(t, err, "attest_level")
	if n := len(kv.store); n != 0 {
		t.Fatalf("%d KV entries after a refused AddAttested, want 0", n)
	}
}

// TestAddAttested_RefusesUndefinedLevel: an unset or misspelled level is
// refused before anything is written. Stored, it would fail login policy
// silently.
func TestAddAttested_RefusesUndefinedLevel(t *testing.T) {
	for _, level := range []auth.AttestationLevel{"", "hardwre", "HARDWARE"} {
		t.Run(string(level), func(t *testing.T) {
			svc, kv := newTestUserAuthFactorService(t, nil)
			rec := svc.(AttestationRecorder)

			err := rec.AddAttested(context.Background(), 7, mtlsFactor("f1", 7, []byte("cred")),
				auth.VerifiedAttestation{Level: level})
			var invalid *auth.InvalidAttestationError
			if !errors.As(err, &invalid) {
				t.Fatalf("error = %v (%T), want *auth.InvalidAttestationError", err, err)
			}
			if !errors.Is(err, auth.ErrInvalidAttestation) {
				t.Error("errors.Is(err, auth.ErrInvalidAttestation) is false")
			}
			if n := len(kv.store); n != 0 {
				t.Fatalf("%d KV entries after a refused AddAttested, want 0", n)
			}
		})
	}
}

// TestAddAttested_SharesAddValidation: the trusted path is Add with a
// different stamp, not a looser Add. The checks that precede the stamp are
// the same ones.
func TestAddAttested_SharesAddValidation(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()
	hardware := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}

	if err := rec.AddAttested(ctx, 7, nil, hardware); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Errorf("nil factor: %v, want ErrInvalidFactor", err)
	}
	if err := rec.AddAttested(ctx, 0, mtlsFactor("f1", 0, []byte("cred")), hardware); !errors.Is(err, auth.ErrInvalidFactor) {
		t.Errorf("zero userID: %v, want ErrInvalidFactor", err)
	}
	if err := rec.AddAttested(ctx, 7, mtlsFactor("f1", 7, []byte("cred")), hardware); err != nil {
		t.Fatalf("first AddAttested: %v", err)
	}
	if err := rec.AddAttested(ctx, 7, mtlsFactor("f2", 7, []byte("cred")), hardware); !errors.Is(err, auth.ErrFactorAlreadyExists) {
		t.Errorf("duplicate credential: %v, want ErrFactorAlreadyExists", err)
	}
}

// TestRotateAttested_RecordsWhatTheCeremonyProved: the rotation twin.
func TestRotateAttested_RecordsWhatTheCeremonyProved(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()

	if err := svc.Add(ctx, 7, fido2Factor("old", 7, []byte("cred-old"))); err != nil {
		t.Fatalf("seed Add: %v", err)
	}
	att := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware, AAGUID: "ee882879"}
	if err := rec.RotateAttested(ctx, "old", fido2Factor("new", 7, []byte("cred-new")), att); err != nil {
		t.Fatalf("RotateAttested: %v", err)
	}

	md := persistedMetadata(t, svc, "new")
	if md[auth.MetadataAttestLevel] != "hardware" || md[auth.MetadataAttestAAGUID] != "ee882879" {
		t.Errorf("rotated factor metadata = %v", md)
	}
	old, err := svc.Get(ctx, "old")
	if err != nil {
		t.Fatalf("Get old: %v", err)
	}
	if old.RevokedAt == nil {
		t.Error("RotateAttested did not revoke the old factor")
	}
}

// TestRotateAttested_RefusesUndefinedLevel: refused before the old factor is
// touched -- a refused rotation that revoked the old factor would be a denial
// of service on top of the bad input.
func TestRotateAttested_RefusesUndefinedLevel(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("cred-old"))); err != nil {
		t.Fatalf("seed Add: %v", err)
	}
	err := rec.RotateAttested(ctx, "old", mtlsFactor("new", 7, []byte("cred-new")),
		auth.VerifiedAttestation{Level: "hardwre"})
	if !errors.Is(err, auth.ErrInvalidAttestation) {
		t.Fatalf("error = %v, want ErrInvalidAttestation", err)
	}
	got, err := svc.List(ctx, 7)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(got) != 1 || got[0].ID != "old" || got[0].RevokedAt != nil {
		t.Fatalf("a refused RotateAttested changed the factor set: %+v", got)
	}
}

// TestRotateAttested_RefusesCallerSuppliedReservedKeys mirrors the Add case.
func TestRotateAttested_RefusesCallerSuppliedReservedKeys(t *testing.T) {
	svc, _ := newTestUserAuthFactorService(t, nil)
	rec := svc.(AttestationRecorder)
	ctx := context.Background()

	if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("cred-old"))); err != nil {
		t.Fatalf("seed Add: %v", err)
	}
	newFactor := reservedMetadataFactor("new", 7, []byte("cred-new"), map[string]string{"attest_aaguid": "x"})
	err := rec.RotateAttested(ctx, "old", newFactor, auth.VerifiedAttestation{Level: auth.AttestationLevelHardware})
	assertReservedRejected(t, err, "attest_aaguid")
	if old, err := svc.Get(ctx, "old"); err != nil || old.RevokedAt != nil {
		t.Fatalf("old factor after refused RotateAttested: %+v, %v", old, err)
	}
}

// passkeyMetadata is the record of one passkey, well formed.
func passkeyMetadata() map[string]string {
	return map[string]string{
		auth.MetadataPasskeyPublicKey: "pQECAyYgASFYIA",
		auth.MetadataPasskeyFlags:     "69",
		auth.MetadataPasskeySignCount: "4294967295",
	}
}

// TestAddConditional_PasskeyKeyRefused: a conditional add is a caller's add. A
// fido2 factor and a condition that holds give it no way into the namespace.
func TestAddConditional_PasskeyKeyRefused(t *testing.T) {
	for key, value := range passkeyMetadata() {
		t.Run(key, func(t *testing.T) {
			svc, kv := newTestUserAuthFactorService(t, nil)
			factor := fido2Factor("f1", 7, []byte("cred-1"))
			factor.Metadata = map[string]string{key: value}

			_, err := svc.AddConditional(context.Background(), 7, factor, auth.FactorAddCondition{NoActiveOfType: true})
			assertPrefixRejected(t, err, key, auth.PasskeyMetadataPrefix)
			if n := len(kv.store); n != 0 {
				t.Errorf("%d KV entries after a refused AddConditional, want 0", n)
			}
		})
	}
}

// TestAddAttested_PasskeyKeysFido2Only: the recorder is the one path into the
// passkey namespace, and it takes exactly the three keys, in their one form,
// on the one factor type a passkey is. Every refusal is of AddAttested and of
// RotateAttested alike, and writes nothing.
func TestAddAttested_PasskeyKeysFido2Only(t *testing.T) {
	ctx := context.Background()
	proved := auth.VerifiedAttestation{Level: auth.AttestationLevelHardware}

	t.Run("recorded on fido2", func(t *testing.T) {
		svc, _ := newTestUserAuthFactorService(t, nil)
		rec := svc.(AttestationRecorder)

		added := fido2Factor("f1", 7, []byte("cred-1"))
		added.Metadata = passkeyMetadata()
		added.Metadata["transports"] = "usb"
		if err := rec.AddAttested(ctx, 7, added, proved); err != nil {
			t.Fatalf("AddAttested: %v", err)
		}
		rotated := fido2Factor("f2", 7, []byte("cred-2"))
		rotated.Metadata = passkeyMetadata()
		rotated.Metadata[auth.MetadataPasskeySignCount] = "0"
		if err := rec.RotateAttested(ctx, "f1", rotated, proved); err != nil {
			t.Fatalf("RotateAttested: %v", err)
		}

		for id, signCount := range map[string]string{"f1": "4294967295", "f2": "0"} {
			want := passkeyMetadata()
			want[auth.MetadataPasskeySignCount] = signCount
			got := persistedMetadata(t, svc, id)
			for key, value := range want {
				if got[key] != value {
					t.Errorf("%s: %s = %q, want %q", id, key, got[key], value)
				}
			}
		}
		if got := persistedMetadata(t, svc, "f1"); got["transports"] != "usb" {
			t.Errorf("ordinary metadata lost: %v", got)
		}
	})

	// refused proposes the factor through both recorder methods and returns
	// their errors, after checking that neither wrote anything.
	refused := func(t *testing.T, build func(id string, userID uint64, key []byte) *auth.AuthFactor, md map[string]string) []error {
		t.Helper()
		svc, kv := newTestUserAuthFactorService(t, nil)
		rec := svc.(AttestationRecorder)

		f := build("new", 7, []byte("cred-new"))
		f.Metadata = md
		addErr := rec.AddAttested(ctx, 7, f, proved)
		if n := len(kv.store); n != 0 {
			t.Errorf("%d KV entries after a refused AddAttested, want 0", n)
		}

		if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("cred-old"))); err != nil {
			t.Fatalf("seed Add: %v", err)
		}
		f = build("new", 7, []byte("cred-new"))
		f.Metadata = md
		rotateErr := rec.RotateAttested(ctx, "old", f, proved)
		got, err := svc.List(ctx, 7)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(got) != 1 || got[0].ID != "old" || got[0].RevokedAt != nil {
			t.Errorf("a refused RotateAttested changed the factor set: %+v", got)
		}
		return []error{addErr, rotateErr}
	}

	for key, value := range passkeyMetadata() {
		t.Run("another type refuses "+key, func(t *testing.T) {
			for _, err := range refused(t, mtlsFactor, map[string]string{key: value}) {
				assertPrefixRejected(t, err, key, auth.PasskeyMetadataPrefix)
			}
		})
	}

	for _, key := range []string{"passkey_not_defined_yet", "Passkey_Flags"} {
		t.Run("fido2 refuses "+key, func(t *testing.T) {
			md := passkeyMetadata()
			md[key] = "1"
			for _, err := range refused(t, fido2Factor, md) {
				assertPrefixRejected(t, err, key, auth.PasskeyMetadataPrefix)
			}
		})
	}

	t.Run("fido2 refuses attest_level beside them", func(t *testing.T) {
		md := passkeyMetadata()
		md[auth.MetadataAttestLevel] = "hardware"
		for _, err := range refused(t, fido2Factor, md) {
			assertReservedRejected(t, err, auth.MetadataAttestLevel)
		}
	})

	for _, tc := range []struct{ name, key, value string }{
		{"empty public key", auth.MetadataPasskeyPublicKey, ""},
		{"padded public key", auth.MetadataPasskeyPublicKey, "pQ=="},
		{"standard alphabet public key", auth.MetadataPasskeyPublicKey, "+/+/"},
		{"public key with a line break", auth.MetadataPasskeyPublicKey, "pQEC\n"},
		{"flags beyond a byte", auth.MetadataPasskeyFlags, "256"},
		{"hexadecimal flags", auth.MetadataPasskeyFlags, "0x45"},
		{"sign count beyond 32 bits", auth.MetadataPasskeySignCount, "4294967296"},
		{"negative sign count", auth.MetadataPasskeySignCount, "-1"},
		{"sign count with a leading zero", auth.MetadataPasskeySignCount, "07"},
		{"empty sign count", auth.MetadataPasskeySignCount, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md := passkeyMetadata()
			md[tc.key] = tc.value
			for _, err := range refused(t, fido2Factor, md) {
				var invalid *auth.InvalidFactorError
				if !errors.As(err, &invalid) {
					t.Fatalf("error = %v (%T), want *auth.InvalidFactorError", err, err)
				}
				if !strings.Contains(invalid.Reason, tc.key) {
					t.Errorf("reason %q does not name %s", invalid.Reason, tc.key)
				}
			}
		})
	}
}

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

// setWriteFailingStore is a store with multi-guarded batches whose write of a
// factor-set record fails once armed, however it is proposed: a guarded
// single-key write fails, and so does a batch carrying it, which -- being one
// all-or-nothing proposal -- then applies none of its writes.
type setWriteFailingStore struct {
	*kvstoretest.GuardedMemoryStore
	armed bool
	err   error
}

func (s *setWriteFailingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if s.armed && strings.HasPrefix(key, userFactorSetPrefix) {
		return false, s.err
	}
	return s.GuardedMemoryStore.PutIfAbsent(ctx, key, value)
}

func (s *setWriteFailingStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if s.armed && strings.HasPrefix(key, userFactorSetPrefix) {
		return false, s.err
	}
	return s.GuardedMemoryStore.CompareAndSwap(ctx, key, expected, next)
}

func (s *setWriteFailingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if s.armed {
		for _, w := range writes {
			if strings.HasPrefix(w.Key, userFactorSetPrefix) {
				return false, s.err
			}
		}
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// newSetWriteFailingService enrolls "keep" and "f" for user 7 and then arms
// the store, so the next factor-set write fails.
func newSetWriteFailingService(t *testing.T) (UserAuthFactorServicer, *setWriteFailingStore) {
	t.Helper()
	store := &setWriteFailingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), err: errors.New("factor-set write failed")}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	ctx := context.Background()
	for _, f := range []*auth.AuthFactor{mtlsFactor("keep", 7, []byte("k0")), mtlsFactor("f", 7, []byte("k1"))} {
		if err := svc.Add(ctx, 7, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	store.armed = true
	return svc, store
}

// hookedBatchStore runs before once, ahead of the first multi-guarded batch
// proposed after it is set: the write another node commits between a plan's
// reads and its batch.
type hookedBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	before func(context.Context, *kvstoretest.GuardedMemoryStore)
}

func (s *hookedBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if hook := s.before; hook != nil {
		s.before = nil
		hook(ctx, s.GuardedMemoryStore)
	}
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func newHookedService(t *testing.T, users UserStateUpdater) (UserAuthFactorServicer, *hookedBatchStore) {
	t.Helper()
	store := &hookedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc, err := NewUserAuthFactorService(UserAuthFactorServiceConfig{KV: store, UserStateUpdater: users})
	if err != nil {
		t.Fatalf("NewUserAuthFactorService: %v", err)
	}
	return svc, store
}

// ---------------------------------------------------------------------------
// Remove
// ---------------------------------------------------------------------------

func TestRemove_revokesAndBumpsTheSetTogether(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	for _, f := range []*auth.AuthFactor{mtlsFactor("keep", 7, []byte("k0")), mtlsFactor("f", 7, []byte("k1"))} {
		if err := h.svc.Add(ctx, 7, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	before := h.set(t, 7)

	if err := h.svc.Remove(ctx, "f", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	got, err := h.svc.Get(ctx, "f")
	if err != nil || got.RevokedAt == nil {
		t.Fatalf("Get after Remove: %+v, %v; want a revoked record", got, err)
	}
	after := h.set(t, 7)
	if after.Version != before.Version+1 {
		t.Errorf("factor-set version = %d, want %d", after.Version, before.Version+1)
	}
	if _, ok := after.Active["f"]; ok {
		t.Error("the revoked factor is still in the factor set")
	}
	if _, ok := after.Active["keep"]; !ok {
		t.Error("the sibling factor left the factor set")
	}
	if len(h.users.calls) != 0 {
		t.Fatalf("a non-last removal changed user state: %+v", h.users.calls)
	}
}

// TestRemove_failedSetWriteRevokesNothing is the split go-qrdb#681's review
// found: the revocation was one write and the factor-set version another, so
// a failed second write left the factor revoked under the version a
// conditional add had been decided against.
func TestRemove_failedSetWriteRevokesNothing(t *testing.T) {
	svc, store := newSetWriteFailingService(t)
	ctx := context.Background()
	before, err := svc.FactorSetVersion(ctx, 7)
	if err != nil {
		t.Fatalf("FactorSetVersion: %v", err)
	}

	if err := svc.Remove(ctx, "f", false); !errors.Is(err, store.err) {
		t.Fatalf("Remove = %v, want the factor-set write failure", err)
	}

	store.armed = false
	got, err := svc.Get(ctx, "f")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.RevokedAt != nil {
		t.Fatal("the revocation landed without its factor-set version")
	}
	if v, err := svc.FactorSetVersion(ctx, 7); err != nil || v != before {
		t.Fatalf("FactorSetVersion = %d, %v; want %d", v, err, before)
	}
}

func TestRemove_lastFactorThroughTheBatch(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, mtlsFactor("only", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	var last *auth.LastFactorError
	if err := h.svc.Remove(ctx, "only", false); !errors.As(err, &last) || last.FactorID != "only" {
		t.Fatalf("Remove without force: want LastFactorError{only}, got %v", err)
	}
	if got, _ := h.svc.Get(ctx, "only"); got == nil || got.RevokedAt != nil {
		t.Fatal("a refused removal revoked the factor")
	}
	if err := h.svc.Remove(ctx, "only", true); err != nil {
		t.Fatalf("Remove force: %v", err)
	}
	if active, ok := h.users.calls[7]; !ok || active {
		t.Fatalf("expected SetUserActive(7, false), got calls=%+v", h.users.calls)
	}
	if len(h.set(t, 7).Active) != 0 {
		t.Fatal("factor set still lists a factor")
	}
}

func TestRemove_contendedFactorSetGivesUp(t *testing.T) {
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc := newScriptedDeleteService(t, store)
	err := svc.Remove(context.Background(), "f", true)
	var contended *FactorSetContendedError
	if !errors.As(err, &contended) || contended.UserID != 7 {
		t.Fatalf("want FactorSetContendedError{UserID: 7}, got %v", err)
	}
	if store.calls != factorSetCommitAttempts {
		t.Fatalf("attempts = %d, want %d", store.calls, factorSetCommitAttempts)
	}
}

func TestRemove_propagatesStoreError(t *testing.T) {
	boom := errors.New("proposal outcome unknown")
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), err: boom}
	svc := newScriptedDeleteService(t, store)
	if err := svc.Remove(context.Background(), "f", true); !errors.Is(err, boom) {
		t.Fatalf("want the store error, got %v", err)
	}
	if store.calls != 1 {
		t.Fatalf("an unknown outcome was retried: %d calls", store.calls)
	}
}

// TestRemove_concurrentDeleteIsNotFound covers a hard Delete committed by
// another node between the removal's reads and its batch: the guard on the
// primary record refuses the batch, and the re-read finds nothing to revoke
// rather than writing the revoked record back.
func TestRemove_concurrentDeleteIsNotFound(t *testing.T) {
	svc, store := newHookedService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("f", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	store.before = func(ctx context.Context, kv *kvstoretest.GuardedMemoryStore) {
		_ = kv.Delete(ctx, primaryKey("f"))
	}
	var nf *auth.FactorNotFoundError
	if err := svc.Remove(ctx, "f", true); !errors.As(err, &nf) || nf.FactorID != "f" {
		t.Fatalf("Remove = %v, want FactorNotFoundError{f}", err)
	}
	if v, _ := store.Get(ctx, primaryKey("f")); v != nil {
		t.Fatalf("the removal resurrected the deleted record: %q", v)
	}
}

// ---------------------------------------------------------------------------
// Rotate
// ---------------------------------------------------------------------------

func TestRotate_commitsTheWholeRotationTogether(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	if err := h.svc.Add(ctx, 7, spkiFactor("old", 7, "cert-old", "spki")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	before := h.set(t, 7)

	if err := h.svc.Rotate(ctx, "old", spkiFactor("new", 7, "cert-new", "spki")); err != nil {
		t.Fatalf("Rotate: %v", err)
	}

	old, err := h.svc.Get(ctx, "old")
	if err != nil || old.RevokedAt == nil {
		t.Fatalf("old factor: %+v, %v; want revoked", old, err)
	}
	after := h.set(t, 7)
	if after.Version != before.Version+1 {
		t.Errorf("factor-set version = %d, want %d", after.Version, before.Version+1)
	}
	if _, ok := after.Active["old"]; ok {
		t.Error("the rotated-out factor is still in the factor set")
	}
	if typ, ok := after.Active["new"]; !ok || typ != auth.AuthFactorMTLS {
		t.Errorf("the rotated-in factor is not in the factor set: %+v", after.Active)
	}
	for name, key := range map[string]string{
		"user index": userIndexKey(7, "new"),
		"credential": lookupKeyFor(auth.AuthFactorMTLS, []byte("cert-new")),
		"spki":       lookupKeyFor(auth.AuthFactorMTLS, []byte("spki")),
	} {
		if got := string(h.value(t, key)); got != "new" {
			t.Errorf("%s entry = %q, want new", name, got)
		}
	}
}

// TestRotate_failedSetWriteChangesNothing is Remove's split in Rotate: the new
// factor, its indexes and the revocation were written one at a time before
// the factor-set version, so a failed version write left the rotation applied
// under the old version.
func TestRotate_failedSetWriteChangesNothing(t *testing.T) {
	svc, store := newSetWriteFailingService(t)
	ctx := context.Background()
	before, err := svc.FactorSetVersion(ctx, 7)
	if err != nil {
		t.Fatalf("FactorSetVersion: %v", err)
	}

	if err := svc.Rotate(ctx, "f", mtlsFactor("g", 7, []byte("k2"))); !errors.Is(err, store.err) {
		t.Fatalf("Rotate = %v, want the factor-set write failure", err)
	}

	store.armed = false
	old, err := svc.Get(ctx, "f")
	if err != nil {
		t.Fatalf("Get old: %v", err)
	}
	if old.RevokedAt != nil {
		t.Fatal("the old factor was revoked without the factor-set version")
	}
	for name, key := range map[string]string{
		"primary":    primaryKey("g"),
		"user index": userIndexKey(7, "g"),
		"credential": lookupKeyFor(auth.AuthFactorMTLS, []byte("k2")),
	} {
		if v, _ := store.Get(ctx, key); v != nil {
			t.Errorf("the new factor's %s was written without the factor-set version: %q", name, v)
		}
	}
	if v, err := svc.FactorSetVersion(ctx, 7); err != nil || v != before {
		t.Fatalf("FactorSetVersion = %d, %v; want %d", v, err, before)
	}
}

func TestRotate_contendedFactorSetGivesUp(t *testing.T) {
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	svc := newScriptedDeleteService(t, store)
	err := svc.Rotate(context.Background(), "f", mtlsFactor("g", 7, []byte("k2")))
	var contended *FactorSetContendedError
	if !errors.As(err, &contended) || contended.UserID != 7 {
		t.Fatalf("want FactorSetContendedError{UserID: 7}, got %v", err)
	}
	if store.calls != factorSetCommitAttempts {
		t.Fatalf("attempts = %d, want %d", store.calls, factorSetCommitAttempts)
	}
}

func TestRotate_propagatesStoreError(t *testing.T) {
	boom := errors.New("proposal outcome unknown")
	store := &scriptedBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), err: boom}
	svc := newScriptedDeleteService(t, store)
	if err := svc.Rotate(context.Background(), "f", mtlsFactor("g", 7, []byte("k2"))); !errors.Is(err, boom) {
		t.Fatalf("want the store error, got %v", err)
	}
	if store.calls != 1 {
		t.Fatalf("an unknown outcome was retried: %d calls", store.calls)
	}
}

// TestRotate_concurrentDeleteIsNotFound is the resurrection a split rotation
// allowed: a hard Delete of the old factor landing before the revocation
// write, which then wrote the deleted record back as revoked.
func TestRotate_concurrentDeleteIsNotFound(t *testing.T) {
	svc, store := newHookedService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	store.before = func(ctx context.Context, kv *kvstoretest.GuardedMemoryStore) {
		_ = kv.Delete(ctx, primaryKey("old"))
	}
	var nf *auth.FactorNotFoundError
	if err := svc.Rotate(ctx, "old", mtlsFactor("new", 7, []byte("k2"))); !errors.As(err, &nf) || nf.FactorID != "old" {
		t.Fatalf("Rotate = %v, want FactorNotFoundError{old}", err)
	}
	for _, key := range []string{primaryKey("old"), primaryKey("new"), lookupKeyFor(auth.AuthFactorMTLS, []byte("k2"))} {
		if v, _ := store.Get(ctx, key); v != nil {
			t.Errorf("%s written by a refused rotation: %q", key, v)
		}
	}
}

// TestRotate_credentialClaimedMidRotation covers an enrollment of the new
// credential committed between the rotation's reads and its batch: the guard
// on the index entry refuses the batch and the re-read names the winner.
func TestRotate_credentialClaimedMidRotation(t *testing.T) {
	svc, store := newHookedService(t, nil)
	ctx := context.Background()
	if err := svc.Add(ctx, 7, mtlsFactor("old", 7, []byte("k"))); err != nil {
		t.Fatalf("Add: %v", err)
	}
	store.before = func(ctx context.Context, kv *kvstoretest.GuardedMemoryStore) {
		_ = kv.Put(ctx, lookupKeyFor(auth.AuthFactorMTLS, []byte("k2")), []byte("intruder"))
	}
	var exists *auth.FactorAlreadyExistsError
	if err := svc.Rotate(ctx, "old", mtlsFactor("new", 7, []byte("k2"))); !errors.As(err, &exists) || exists.FactorID != "intruder" {
		t.Fatalf("Rotate = %v, want FactorAlreadyExistsError{intruder}", err)
	}
	if old, err := svc.Get(ctx, "old"); err != nil || old.RevokedAt != nil {
		t.Fatalf("old factor after a refused rotation: %+v, %v", old, err)
	}
}

// TestRotate_refusesAnIDInUse pins that a caller-chosen id naming an
// existing factor is refused rather than overwriting that factor's record.
func TestRotate_refusesAnIDInUse(t *testing.T) {
	h := newDeleteHarness(t)
	ctx := context.Background()
	for _, f := range []*auth.AuthFactor{mtlsFactor("other", 7, []byte("k0")), mtlsFactor("old", 7, []byte("k1"))} {
		if err := h.svc.Add(ctx, 7, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	var exists *auth.FactorAlreadyExistsError
	if err := h.svc.Rotate(ctx, "old", mtlsFactor("other", 7, []byte("k2"))); !errors.As(err, &exists) || exists.FactorID != "other" {
		t.Fatalf("Rotate = %v, want FactorAlreadyExistsError{other}", err)
	}
	got, err := h.svc.Get(ctx, "other")
	if err != nil || string(got.Credential) != "k0" {
		t.Fatalf("the existing factor was overwritten: %+v, %v", got, err)
	}
}

// countingBatchStore counts the multi-guarded batches proposed through it.
type countingBatchStore struct {
	*kvstoretest.GuardedMemoryStore
	batches int
}

func (s *countingBatchStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	s.batches++
	return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// TestRoutedRemoveAndRotate_commitThroughTheBatch drives Remove and Rotate
// through the routing service over a prefix tenant: its namespaced store must
// keep the multi-guarded batch, so each commits as one batch there too.
func TestRoutedRemoveAndRotate_commitThroughTheBatch(t *testing.T) {
	shared := &countingBatchStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	tenants, err := tenant.NewKVTenantService(shared, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	if _, err := tenants.CreateTenant(context.Background(), "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	res, err := tenant.NewStoreResolver(shared, nil, tenants)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	svc, err := NewRoutingUserAuthFactorService(RoutingUserAuthFactorServiceConfig{Resolver: res})
	if err != nil {
		t.Fatalf("NewRoutingUserAuthFactorService: %v", err)
	}
	ctx := ctxFor("acme")
	for _, f := range []*auth.AuthFactor{mtlsFactor("keep", 1, []byte("k0")), mtlsFactor("old", 1, []byte("k1"))} {
		if err := svc.Add(ctx, 1, f); err != nil {
			t.Fatalf("Add %s: %v", f.ID, err)
		}
	}
	version := func() uint64 {
		t.Helper()
		v, err := svc.FactorSetVersion(ctx, 1)
		if err != nil {
			t.Fatalf("FactorSetVersion: %v", err)
		}
		return v
	}

	before, batches := version(), shared.batches
	if err := svc.Rotate(ctx, "old", mtlsFactor("new", 1, []byte("k2"))); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if shared.batches != batches+1 || version() != before+1 {
		t.Fatalf("Rotate: %d batches, version %d; want 1 batch and version %d", shared.batches-batches, version(), before+1)
	}

	before, batches = version(), shared.batches
	if err := svc.Remove(ctx, "new", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if shared.batches != batches+1 || version() != before+1 {
		t.Fatalf("Remove: %d batches, version %d; want 1 batch and version %d", shared.batches-batches, version(), before+1)
	}
}
