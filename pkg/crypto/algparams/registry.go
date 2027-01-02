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

package algparams

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"hash"

	"golang.org/x/crypto/chacha20poly1305"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
)

// Algorithm identifiers: the names the cryptographic agility contract gives
// the algorithms, compared exactly. AES256GCM, HKDFSHA256 and HMACSHA256 are
// the defaults. ChaCha20Poly1305 is refused while FIPS 140 mode is in effect.
const (
	AES256GCM        = "AES-256-GCM"
	ChaCha20Poly1305 = "ChaCha20-Poly1305"
	HKDFSHA256       = "HKDF-SHA-256"
	HKDFSHA384       = "HKDF-SHA-384"
	HKDFSHA512       = "HKDF-SHA-512"
	HMACSHA256       = "HMAC-SHA-256"
	HMACSHA384       = "HMAC-SHA-384"
	HMACSHA512       = "HMAC-SHA-512"
)

// Selection names the algorithms a construction writes with. An empty field
// is the default of that use, so the zero value selects the defaults, and a
// construction ignores the uses it does not have. It decides nothing on
// reading: a record is opened with the algorithms its own header names.
type Selection struct {
	AEAD string
	KDF  string
	MAC  string
}

// The uses an algorithm is named for, as UnsupportedAlgorithmError.Use reports
// them.
const (
	useAEAD = "AEAD"
	useKDF  = "KDF"
	useMAC  = "MAC"
)

// aes256KeySize is the only key length AES-256-GCM takes; aes.NewCipher alone
// would accept a shorter key and build a weaker cipher under the same name.
const aes256KeySize = 32

// entry is one algorithm of the registry. An algorithm that is not
// fipsApproved is refused while FIPS 140 mode is in effect.
type entry[P any] struct {
	fipsApproved bool
	primitive    P
}

type aeadFunc func(key []byte) (cipher.AEAD, error)

type kdfPrimitive struct {
	maxOutput uint32
	derive    func(secret, salt []byte, info string, length int) ([]byte, error)
}

type macFunc func(key []byte) hash.Hash

var (
	aeads = map[string]entry[aeadFunc]{
		AES256GCM:        {fipsApproved: true, primitive: newAES256GCM},
		ChaCha20Poly1305: {primitive: newChaCha20Poly1305},
	}
	kdfs = map[string]entry[kdfPrimitive]{
		HKDFSHA256: {fipsApproved: true, primitive: hkdfPrimitive(sha256.New, sha256.Size)},
		HKDFSHA384: {fipsApproved: true, primitive: hkdfPrimitive(sha512.New384, sha512.Size384)},
		HKDFSHA512: {fipsApproved: true, primitive: hkdfPrimitive(sha512.New, sha512.Size)},
	}
	macs = map[string]entry[macFunc]{
		HMACSHA256: {fipsApproved: true, primitive: func(key []byte) hash.Hash {
			return hmac.New(sha256.New, key)
		}},
		HMACSHA384: {fipsApproved: true, primitive: func(key []byte) hash.Hash {
			return hmac.New(sha512.New384, key)
		}},
		HMACSHA512: {fipsApproved: true, primitive: func(key []byte) hash.Hash {
			return hmac.New(sha512.New, key)
		}},
	}
)

// hkdfPrimitive is HKDF over the hash newHash builds, whose output is size
// bytes.
func hkdfPrimitive(newHash func() hash.Hash, size uint32) kdfPrimitive {
	return kdfPrimitive{
		// RFC 5869, section 2.3: at most 255 blocks of the hash.
		maxOutput: 255 * size,
		derive: func(secret, salt []byte, info string, length int) ([]byte, error) {
			return hkdf.Key(newHash, secret, salt, info, length)
		},
	}
}

// lookup returns the primitive registered under name, or
// *UnsupportedAlgorithmError when there is none or the build does not allow it.
func lookup[P any](table map[string]entry[P], use, name string) (P, error) {
	e, ok := table[name]
	if !ok {
		var none P
		return none, &UnsupportedAlgorithmError{Use: use, Name: name}
	}
	if !e.fipsApproved && quicraftseal.FIPSEnabled() {
		var none P
		return none, &UnsupportedAlgorithmError{Use: use, Name: name, FIPS: true}
	}
	return e.primitive, nil
}

func newAES256GCM(key []byte) (cipher.AEAD, error) {
	if len(key) != aes256KeySize {
		return nil, &aesgcm.InvalidKeyLengthError{Expected: aes256KeySize, Actual: len(key)}
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, &aesgcm.CipherError{Op: "create cipher", Err: err}
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func newChaCha20Poly1305(key []byte) (cipher.AEAD, error) {
	if len(key) != chacha20poly1305.KeySize {
		return nil, &aesgcm.InvalidKeyLengthError{Expected: chacha20poly1305.KeySize, Actual: len(key)}
	}
	aead, err := chacha20poly1305.New(key)
	if err != nil {
		return nil, &aesgcm.CipherError{Op: "create cipher", Err: err}
	}
	return randomNonceAEAD{aead}, nil
}

// randomNonceAEAD gives an AEAD that takes its nonce from the caller the frame
// of cipher.NewGCMWithRandomNonce: Seal draws the nonce and puts it in front of
// the ciphertext, Open reads it there, and both take a nil nonce. Neither works
// in place: dst must not overlap the input.
type randomNonceAEAD struct {
	inner cipher.AEAD
}

func (a randomNonceAEAD) NonceSize() int { return 0 }

func (a randomNonceAEAD) Overhead() int { return a.inner.NonceSize() + a.inner.Overhead() }

func (a randomNonceAEAD) Seal(dst, nonce, plaintext, additionalData []byte) []byte {
	if len(nonce) != 0 {
		panic("algparams: a nonce was given to an AEAD that draws its own")
	}
	drawn := make([]byte, a.inner.NonceSize())
	_, _ = rand.Read(drawn) // It never fails: the program ends when the system has no randomness.
	return a.inner.Seal(append(dst, drawn...), drawn, plaintext, additionalData)
}

func (a randomNonceAEAD) Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	if len(nonce) != 0 {
		panic("algparams: a nonce was given to an AEAD that reads its own")
	}
	size := a.inner.NonceSize()
	if len(ciphertext) < a.Overhead() {
		return nil, &aesgcm.DataTooShortError{MinSize: a.Overhead(), ActualSize: len(ciphertext)}
	}
	return a.inner.Open(dst, ciphertext[:size], ciphertext[size:], additionalData)
}

// NewAEAD returns the AEAD the header names, keyed with key. The algorithm is
// checked before the key is looked at.
//
// The AEAD draws its own nonce and puts it in front of the ciphertext: its
// NonceSize is 0, and Seal and Open take a nil nonce. The caller passes the
// header's bytes in the associated data.
func (h Header) NewAEAD(key []byte) (cipher.AEAD, error) {
	build, err := lookup(aeads, useAEAD, h.AEAD)
	if err != nil {
		return nil, err
	}
	return build(key)
}

// DeriveKey derives KDFOutputLength bytes from secret with the KDF the header
// names. The caller puts the header's bytes in info, so that a changed header
// derives a different key.
func (h Header) DeriveKey(secret, salt []byte, info string) ([]byte, error) {
	kdf, err := h.checkedKDF()
	if err != nil {
		return nil, err
	}
	return kdf.derive(secret, salt, info, int(h.KDFOutputLength))
}

// NewMAC returns the MAC the header names, keyed with key. The caller writes
// the header's bytes to it before the message.
func (h Header) NewMAC(key []byte) (hash.Hash, error) {
	build, err := lookup(macs, useMAC, h.MAC)
	if err != nil {
		return nil, err
	}
	return build(key), nil
}
