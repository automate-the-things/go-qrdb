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

package vlog

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/hex"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// Golden fixtures of a log's signing records. Neither record carries a
// format version: the version in their fixture names is the key version
// (FirstKeyVersion), the one version these records are written under.
//
//   - vlog-signing-key.v1.bin: the value of a log's k/<version> record, the
//     PKCS#8 encoding of the head-signing key.
//   - vlog-checkpoint.v1.txt: a checkpoint record's value, the C2SP signed
//     note RenderCheckpoint publishes for a head signed with that key.
const (
	vlogSigningKeyFormat = "vlog-signing-key"
	vlogCheckpointFormat = "vlog-checkpoint"
	vlogVersionConst     = "vlog.FirstKeyVersion (key version; the record has no format version)"
	goldenVlogOrigin     = "qrdb.example/tenant-a/db/audit"
	goldenVlogKeyName    = "qrdb.example/tenant-a/db/audit"
	goldenVlogSize       = uint64(42)
)

// goldenVlogSeed is the Ed25519 seed of the fixtures' key. Ed25519 signing
// is deterministic, so the signed note re-renders byte for byte.
var goldenVlogSeed = bytes.Repeat([]byte{0x5a}, ed25519.SeedSize)

func goldenVlogRoot() []byte {
	root, _ := hex.DecodeString("9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08")
	return root
}

// goldenHeadSigner signs heads with the fixtures' Ed25519 key.
type goldenHeadSigner struct {
	key  ed25519.PrivateKey
	hash uint32
}

func newGoldenHeadSigner(t *testing.T) goldenHeadSigner {
	t.Helper()
	key := ed25519.NewKeyFromSeed(goldenVlogSeed)
	h, err := KeyHash(goldenVlogKeyName, key.Public())
	if err != nil {
		t.Fatalf("KeyHash: %v", err)
	}
	return goldenHeadSigner{key: key, hash: h}
}

func (s goldenHeadSigner) Name() string                 { return goldenVlogKeyName }
func (s goldenHeadSigner) KeyHash() uint32              { return s.hash }
func (s goldenHeadSigner) KeyVersion() uint32           { return FirstKeyVersion }
func (s goldenHeadSigner) SignatureType() SignatureType { return SignatureEd25519 }
func (s goldenHeadSigner) Public() crypto.PublicKey     { return s.key.Public() }
func (s goldenHeadSigner) Sign(_ context.Context, msg []byte) ([]byte, error) {
	return ed25519.Sign(s.key, msg), nil
}

// TestVlogSigningKeyGolden_Current guards the bytes of a k/<version> record.
func TestVlogSigningKeyGolden_Current(t *testing.T) {
	k, err := NewSigningKey(FirstKeyVersion, ed25519.NewKeyFromSeed(goldenVlogSeed))
	if err != nil {
		t.Fatalf("NewSigningKey: %v", err)
	}
	formatgolden.Current(t, vlogSigningKeyFormat, vlogVersionConst, uint64(FirstKeyVersion), "bin", k.PKCS8)
}

// TestVlogSigningKeyGolden_Fixtures reads every checked-in signing-key
// fixture back into a signer with current code.
func TestVlogSigningKeyGolden_Fixtures(t *testing.T) {
	wantPub, _ := x509.MarshalPKIXPublicKey(ed25519.NewKeyFromSeed(goldenVlogSeed).Public())
	for _, f := range formatgolden.Fixtures(t, vlogSigningKeyFormat) {
		signer, typ, err := SigningKey{Version: uint32(f.Version), PKCS8: f.Data}.Signer()
		if err != nil {
			formatgolden.DecodeFailed(t, vlogSigningKeyFormat, vlogVersionConst, f, err)
		}
		gotPub, err := x509.MarshalPKIXPublicKey(signer.Public())
		if err != nil {
			formatgolden.DecodeFailed(t, vlogSigningKeyFormat, vlogVersionConst, f, err)
		}
		formatgolden.Field(t, vlogSigningKeyFormat, vlogVersionConst, f, "signature type", typ, SignatureEd25519)
		formatgolden.Field(t, vlogSigningKeyFormat, vlogVersionConst, f, "public key", hex.EncodeToString(gotPub), hex.EncodeToString(wantPub))
	}
}

// TestVlogCheckpointGolden_Current signs the golden head and guards the bytes
// of the signed note RenderCheckpoint writes.
func TestVlogCheckpointGolden_Current(t *testing.T) {
	s := newGoldenHeadSigner(t)
	h, err := SignHead(context.Background(), s, goldenVlogOrigin, goldenVlogSize, goldenVlogRoot())
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	note, err := RenderCheckpoint(goldenVlogOrigin, h, s.Name(), s.KeyHash())
	if err != nil {
		t.Fatalf("RenderCheckpoint: %v", err)
	}
	formatgolden.Current(t, vlogCheckpointFormat, vlogVersionConst, uint64(FirstKeyVersion), "txt", note)
}

// TestVlogCheckpointGolden_Fixtures verifies every checked-in checkpoint
// fixture with current code and checks the head it describes.
func TestVlogCheckpointGolden_Fixtures(t *testing.T) {
	s := newGoldenHeadSigner(t)
	for _, f := range formatgolden.Fixtures(t, vlogCheckpointFormat) {
		h, err := VerifyCheckpoint(f.Data, goldenVlogOrigin, goldenVlogKeyName, s.Public())
		if err != nil {
			formatgolden.DecodeFailed(t, vlogCheckpointFormat, vlogVersionConst, f, err)
		}
		formatgolden.Field(t, vlogCheckpointFormat, vlogVersionConst, f, "size", h.Size, goldenVlogSize)
		formatgolden.Field(t, vlogCheckpointFormat, vlogVersionConst, f, "root", hex.EncodeToString(h.Root), hex.EncodeToString(goldenVlogRoot()))
		formatgolden.Field(t, vlogCheckpointFormat, vlogVersionConst, f, "signature type", h.SignatureType, SignatureEd25519)
	}
}
