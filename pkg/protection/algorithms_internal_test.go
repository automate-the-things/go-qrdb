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

package protection

import (
	"crypto/fips140"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestAlgorithms_EveryNamedAlgorithmHasClass: every cipher, key derivation and
// share-envelope suite a barrier can use has a class, and the lengths a report states
// for a cipher are the cipher's own. An algorithm go-qrdb does not know is
// reported by name, without a class. GODEBUG=fips140=only refuses to build
// exactly the ciphers that are not approved; they keep their class.
func TestAlgorithms_EveryNamedAlgorithmHasClass(t *testing.T) {
	approved := map[seal.SymmetricAlgorithm]bool{
		quicraftseal.AlgAES128GCM: true, quicraftseal.AlgAES192GCM: true, quicraftseal.AlgAES256GCM: true,
	}
	ciphers := 0
	for value := range 256 {
		id := seal.SymmetricAlgorithm(value)
		if !id.Valid() {
			require.Empty(t, cipherAlgorithm(id).Class, "%s is no cipher", id)
			continue
		}
		ciphers++
		got := cipherAlgorithm(id)
		require.Equal(t, keydelivery.ClassNone, got.Class, "%s has no class", id)

		aead, err := quicraftseal.NewSoftwareAEADProvider().NewAEAD(id, make([]byte, got.KeyLength))
		if fips140.Enforced() && !approved[id] {
			require.ErrorContains(t, err, "not allowed in FIPS 140-only mode", "%s", id)
			continue
		}
		require.NoError(t, err, "%s", id)
		overhead := aead.Overhead()
		if aead.NonceSize() == 0 { // it draws the nonce and counts it as overhead
			overhead -= got.NonceLength
		} else {
			require.Equal(t, aead.NonceSize(), got.NonceLength, "%s", id)
		}
		require.Equal(t, overhead, got.TagLength, "%s", id)
	}
	require.NotZero(t, ciphers)

	for version, name := range map[seal.KDFVersion]string{
		seal.KDFArgon2id: "Argon2id", seal.KDFPbkdf2SHA256: "PBKDF2-SHA-256",
	} {
		require.Equal(t, Algorithm{Name: name, Class: "none"}, named(derivationName(version)))
	}
	for _, name := range []string{hkdfSHA256, shamirSplit} {
		require.Equal(t, keydelivery.ClassNone, named(name).Class, name)
	}
	suites := map[string]keydelivery.AlgorithmClass{
		keydelivery.KEMP256: "classical", keydelivery.KEMP384: "classical", keydelivery.KEMX25519: "classical",
		keydelivery.KEMMLKEM768X25519: "hybrid", keydelivery.KEMMLKEM768P256: "hybrid", keydelivery.KEMMLKEM1024P384: "hybrid",
		keydelivery.KEMMLKEM768: "post-quantum", keydelivery.KEMMLKEM1024: "post-quantum",
	}
	require.Len(t, suites, len(keydelivery.SuiteNames()))
	for _, name := range keydelivery.SuiteNames() {
		require.NotEmpty(t, suites[name], name)
		require.Equal(t, suites[name], named(name).Class, name)
	}
	require.Equal(t, Algorithm{Name: "KDF version 9"}, named(derivationName(9)))
}
