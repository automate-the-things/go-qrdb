// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ceremony

import (
	"bytes"
	"crypto/ecdh"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The share envelope golden fixture is the JSON envelope sealShareEnvelope
// writes for a fixed holder, roster and test-only P-256 recipient key. HPKE
// sealing is randomised, so the ciphertext is taken from the fixture: the
// guard re-encodes the fixture's envelope byte for byte, re-seals today and
// compares every field but the ciphertext, and opens every fixture with the
// fixed key, which proves the HPKE info binding (ShareEnvelope.info) is
// unchanged too.
const (
	shareEnvelopeFormat       = "share-envelope"
	shareEnvelopeVersionConst = "ceremony.shareEnvelopeVersion"
	goldenShareValue          = "c2hhcmUtdmFsdWUtZ29sZGVu"
	goldenShareHolder         = "alice"
	goldenShareDistribution   = "dist-golden-1"
	goldenShareRosterDigest   = "roster-digest-golden"
)

// goldenShareKey is a fixed, test-only P-256 recipient key.
func goldenShareKey(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	scalar := sha256.Sum256([]byte("qrdb share-envelope golden fixture recipient"))
	key, err := ecdh.P256().NewPrivateKey(scalar[:])
	if err != nil {
		t.Fatalf("P-256 key: %v", err)
	}
	return key
}

func goldenSealShareEnvelope(t *testing.T) []byte {
	t.Helper()
	roster := &seal.HolderRoster{Domain: seal.DomainUnseal, Threshold: 2, Total: 3, Distribution: goldenShareDistribution}
	holder := &seal.RosterHolder{Username: goldenShareHolder, ShareIndex: 2}
	rec := &PersistentOfficer{EncryptionKEM: keydelivery.KEMP256, EncryptionKey: goldenShareKey(t).PublicKey().Bytes()}
	raw, err := sealShareEnvelope(ScopeSystem, roster, []byte(goldenShareRosterDigest), holder, rec, []byte(goldenShareValue))
	if err != nil {
		t.Fatalf("sealShareEnvelope: %v", err)
	}
	return raw
}

// withoutCiphertext returns the envelope's JSON with its ciphertext
// cleared, the part of a sealed envelope that is deterministic.
func withoutCiphertext(t *testing.T, env ShareEnvelope) []byte {
	t.Helper()
	env.Ciphertext = nil
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return b
}

// TestShareEnvelopeGolden_Current guards the share envelope written at
// shareEnvelopeVersion.
func TestShareEnvelopeGolden_Current(t *testing.T) {
	fresh := goldenSealShareEnvelope(t)
	freshEnv, err := ParseShareEnvelope(fresh)
	if err != nil {
		t.Fatalf("ParseShareEnvelope(fresh): %v", err)
	}
	env := formatgolden.Value(t, shareEnvelopeFormat, shareEnvelopeVersion, "json",
		ParseShareEnvelope, func() *ShareEnvelope { return freshEnv })
	again, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	formatgolden.Current(t, shareEnvelopeFormat, shareEnvelopeVersionConst, shareEnvelopeVersion, "json", again)

	if got, want := withoutCiphertext(t, *freshEnv), withoutCiphertext(t, *env); !bytes.Equal(got, want) {
		t.Fatalf("sealShareEnvelope writes %s, golden fixture has %s.\n%s",
			got, want, formatgolden.Advice(shareEnvelopeFormat, shareEnvelopeVersionConst))
	}
	if len(freshEnv.Ciphertext) != len(env.Ciphertext) {
		t.Fatalf("sealed ciphertext length %d, golden fixture length %d.\n%s",
			len(freshEnv.Ciphertext), len(env.Ciphertext), formatgolden.Advice(shareEnvelopeFormat, shareEnvelopeVersionConst))
	}
}

// TestShareEnvelopeGolden_Fixtures parses and opens every checked-in share
// envelope with current code.
func TestShareEnvelopeGolden_Fixtures(t *testing.T) {
	key := goldenShareKey(t)
	for _, f := range formatgolden.Fixtures(t, shareEnvelopeFormat) {
		env, err := ParseShareEnvelope(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, shareEnvelopeFormat, shareEnvelopeVersionConst, f, err)
		}
		field := func(name string, got, want any) {
			t.Helper()
			formatgolden.Field(t, shareEnvelopeFormat, shareEnvelopeVersionConst, f, name, got, want)
		}
		field("version", env.Version, f.Version)
		field("kem", env.KEM, keydelivery.KEMP256)
		field("scope", env.Scope, ScopeSystem.String())
		field("domain", env.Domain, seal.DomainUnseal)
		field("holder", env.Holder, goldenShareHolder)
		field("share_index", env.ShareIndex, 2)
		field("threshold", env.Threshold, 2)
		field("total", env.Total, 3)
		field("distribution", env.Distribution, goldenShareDistribution)
		field("roster_digest", env.RosterDigest, hex.EncodeToString([]byte(goldenShareRosterDigest)))

		share, err := env.OpenWithKey(key)
		if err != nil {
			formatgolden.DecodeFailed(t, shareEnvelopeFormat, shareEnvelopeVersionConst, f, err)
		}
		field("share", string(share), goldenShareValue)
	}
}
