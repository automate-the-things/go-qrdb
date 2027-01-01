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

package volume

import (
	"bytes"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// testVolumeKeyHeader names the algorithm every volume key is derived with
// today.
func testVolumeKeyHeader() algparams.Header {
	return algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: volumeKeyLen}
}

// TestDeriveVolumeKey_HeaderBoundIntoDerivation recomputes the key from its
// published definition. One KDF is registered and a volume key has one length,
// so no second header is valid to compare with: what proves the binding is
// that the header's stored bytes stand in the info string, and that the key
// without them is another one.
func TestDeriveVolumeKey_HeaderBoundIntoDerivation(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)
	stored, err := testVolumeKeyHeader().MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	expand := func(info string) VolumeKey {
		t.Helper()
		out, err := hkdf.Key(sha256.New, masterKey, nil, info, volumeKeyLen)
		if err != nil {
			t.Fatalf("hkdf.Key: %v", err)
		}
		return VolumeKey(out)
	}

	got, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	const names = "\x00\x00\x00\x00\x00\x00\x00\x06node-1" + "\x00\x00\x00\x00\x00\x00\x00\x04fast"
	if want := expand("qrdb/volume/v2\x00" + string(stored) + names); got != want {
		t.Fatalf("key = %x, want %x: the header's bytes are not in the info string", got, want)
	}
	if got == expand("qrdb/volume/v2\x00"+names) {
		t.Fatal("the key is the one derived without the header")
	}
	changed := bytes.Clone(stored)
	changed[len(changed)-1] ^= 0x01
	if got == expand("qrdb/volume/v2\x00"+string(changed)+names) {
		t.Fatal("a changed header derives the same key")
	}
}

// TestDeriveVolumeKey_HeaderThatDoesNotFit: a header that is valid in itself
// but does not describe a volume key is refused, never cut or padded to fit.
func TestDeriveVolumeKey_HeaderThatDoesNotFit(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)
	isMalformed := func(err error) bool {
		var target *algparams.MalformedHeaderError
		return errors.As(err, &target)
	}
	isUnsupported := func(err error) bool {
		var target *algparams.UnsupportedAlgorithmError
		return errors.As(err, &target)
	}
	cases := []struct {
		name   string
		change func(h *algparams.Header)
		cause  func(error) bool
	}{
		{"short key", func(h *algparams.Header) { h.KDFOutputLength = volumeKeyLen - 1 }, isMalformed},
		{"long key", func(h *algparams.Header) { h.KDFOutputLength = volumeKeyLen + 1 }, isMalformed},
		{"with an AEAD", func(h *algparams.Header) { h.AEAD = algparams.AES256GCM }, isMalformed},
		{"with a MAC", func(h *algparams.Header) { h.MAC = algparams.HMACSHA256 }, isMalformed},
		{"without a KDF", func(h *algparams.Header) { *h = algparams.Header{MAC: algparams.HMACSHA256} }, isMalformed},
		{"empty", func(h *algparams.Header) { *h = algparams.Header{} }, isMalformed},
		{"unknown KDF", func(h *algparams.Header) { h.KDF = "HKDF-MD5" }, isUnsupported},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := testVolumeKeyHeader()
			c.change(&h)
			key, err := DeriveVolumeKey(masterKey, h, "node-1", "fast")
			var target *VolumeKeyDerivationError
			if !errors.As(err, &target) || !c.cause(err) {
				t.Fatalf("DeriveVolumeKey error = %v, want *VolumeKeyDerivationError with the header's fault", err)
			}
			if target.NodeID != "node-1" || target.Pool != "fast" {
				t.Fatalf("error names node %q pool %q, want node-1 and fast", target.NodeID, target.Pool)
			}
			if key != (VolumeKey{}) {
				t.Fatal("a refused header still gave a key")
			}
		})
	}
}

func TestDeriveVolumeKey_DeterministicForSameInputs(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)

	k1, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	k2, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	if k1 != k2 {
		t.Fatalf("DeriveVolumeKey is not deterministic: %x != %x", k1, k2)
	}
}

func TestDeriveVolumeKey_DiffersByNodeAndPool(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)

	base, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	byNode, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-2", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	byPool, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "bulk")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}

	if base == byNode {
		t.Fatalf("two nodes derived the same key for the same pool")
	}
	if base == byPool {
		t.Fatalf("two pools derived the same key on the same node")
	}
}

// TestDeriveVolumeKey_NamesWithSeparatorsStayApart: two pairs that read the
// same when a zero byte joins them derive different keys.
func TestDeriveVolumeKey_NamesWithSeparatorsStayApart(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)
	first, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node\x00a", "b")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	second, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node", "a\x00b")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	if first == second {
		t.Fatal("both pairs derive the same key")
	}
}

func TestDeriveVolumeKey_EmptyMasterKey(t *testing.T) {
	_, err := DeriveVolumeKey(nil, testVolumeKeyHeader(), "node-1", "fast")
	var target *InvalidMasterKeyError
	if !errors.As(err, &target) {
		t.Fatalf("DeriveVolumeKey(nil, ...) error = %v, want *InvalidMasterKeyError", err)
	}
}

func TestDeriveVolumeKey_EmptyIdentity(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)

	cases := []struct {
		name   string
		nodeID string
		pool   string
	}{
		{"empty node id", "", "fast"},
		{"empty pool", "node-1", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), c.nodeID, c.pool)
			var target *InvalidVolumeIdentityError
			if !errors.As(err, &target) {
				t.Fatalf("DeriveVolumeKey error = %v, want *InvalidVolumeIdentityError", err)
			}
		})
	}
}

func TestVolumeKey_WipeZeroesInPlace(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, 32)
	key, err := DeriveVolumeKey(masterKey, testVolumeKeyHeader(), "node-1", "fast")
	if err != nil {
		t.Fatalf("DeriveVolumeKey: %v", err)
	}
	if key == (VolumeKey{}) {
		t.Fatal("derived key was all zeros before Wipe, test is not exercising anything")
	}
	key.Wipe()
	if key != (VolumeKey{}) {
		t.Fatalf("Wipe did not zero the key: %x", key)
	}
	// Wipe is safe to call again.
	key.Wipe()
}
