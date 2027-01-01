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

package keydelivery

import (
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/hpke"
	"crypto/x509"
	"sort"
)

// Suite names. A name selects a whole RFC 9180 ciphersuite (KEM, KDF and AEAD),
// so a recipient key recorded with its suite name fully determines how a
// payload sealed to it is opened. The names are those of the cryptographic
// agility contract of go-xkms, <KEM>/<KDF>/<AEAD>, with a hybrid KEM written
// as its elliptic-curve half, a plus sign and its ML-KEM half, and they are
// matched exactly. They are wire and storage identifiers: each is recorded
// next to every enrolled share-holder encryption key and carried in every
// share envelope.
//
// Every KEM is provided by the Go standard library's crypto/hpke. The KDF
// follows the strength of the KEM, and the AEAD is AES-256-GCM throughout.
const (
	// KEMP256 is DHKEM(P-256, HKDF-SHA256) with HKDF-SHA256 and AES-256-GCM.
	// It is what node key delivery has always used.
	KEMP256 = "DHKEM-P-256/HKDF-SHA-256/AES-256-GCM"

	// KEMP384 is DHKEM(P-384, HKDF-SHA384) with HKDF-SHA384 and AES-256-GCM.
	KEMP384 = "DHKEM-P-384/HKDF-SHA-384/AES-256-GCM"

	// KEMX25519 is DHKEM(X25519, HKDF-SHA256) with HKDF-SHA256 and
	// AES-256-GCM. It serves hardware keys that support X25519 but not the
	// NIST curves.
	KEMX25519 = "DHKEM-X25519/HKDF-SHA-256/AES-256-GCM"

	// KEMMLKEM768X25519 is the post-quantum hybrid MLKEM768-X25519 ("X-Wing",
	// draft-ietf-hpke-pq) with HKDF-SHA256 and AES-256-GCM. A payload sealed
	// to it stays confidential unless BOTH ML-KEM-768 and X25519 are broken.
	KEMMLKEM768X25519 = "DHKEM-X25519+ML-KEM-768/HKDF-SHA-256/AES-256-GCM"

	// KEMMLKEM768P256 is the post-quantum hybrid MLKEM768-P256
	// (draft-ietf-hpke-pq) with HKDF-SHA256 and AES-256-GCM. Both halves are
	// FIPS 140-3 approved.
	KEMMLKEM768P256 = "DHKEM-P-256+ML-KEM-768/HKDF-SHA-256/AES-256-GCM"

	// KEMMLKEM1024P384 is the post-quantum hybrid MLKEM1024-P384
	// (draft-ietf-hpke-pq) with HKDF-SHA384 and AES-256-GCM. Both halves are
	// FIPS 140-3 approved.
	KEMMLKEM1024P384 = "DHKEM-P-384+ML-KEM-1024/HKDF-SHA-384/AES-256-GCM"

	// KEMMLKEM768 is ML-KEM-768 alone (draft-ietf-hpke-pq) with HKDF-SHA256
	// and AES-256-GCM. No classical key agreement stands behind it.
	KEMMLKEM768 = "ML-KEM-768/HKDF-SHA-256/AES-256-GCM"

	// KEMMLKEM1024 is ML-KEM-1024 alone (draft-ietf-hpke-pq) with HKDF-SHA384
	// and AES-256-GCM. No classical key agreement stands behind it.
	KEMMLKEM1024 = "ML-KEM-1024/HKDF-SHA-384/AES-256-GCM"
)

// suiteClass says what the confidentiality of a suite rests on. It also fixes
// the key halves a recipient holds, which is what NewDecrypter reads it for.
type suiteClass int

const (
	// classClassical is an elliptic-curve key agreement alone.
	classClassical suiteClass = iota

	// classHybrid is an elliptic-curve key agreement together with ML-KEM.
	classHybrid

	// classPostQuantum is ML-KEM alone.
	classPostQuantum
)

// Suite is one algorithm-agile HPKE ciphersuite. It is the single HPKE
// implementation in this module: node key delivery and share-holder envelopes
// both seal and open through it.
type Suite struct {
	name  string
	class suiteClass
	kem   hpke.KEM
	kdf   hpke.KDF
	aead  hpke.AEAD

	// fipsApproved reports whether every primitive of the suite is FIPS
	// 140-3 approved. Only approved suites are served in FIPS mode.
	fipsApproved bool
}

// suites is the KEM registry. It is fixed at build time: a suite is a
// security decision, not a runtime extension point.
var suites = map[string]*Suite{
	KEMP256:           {name: KEMP256, class: classClassical, kem: hpke.DHKEM(ecdh.P256()), kdf: hpke.HKDFSHA256(), aead: hpke.AES256GCM(), fipsApproved: true},
	KEMP384:           {name: KEMP384, class: classClassical, kem: hpke.DHKEM(ecdh.P384()), kdf: hpke.HKDFSHA384(), aead: hpke.AES256GCM(), fipsApproved: true},
	KEMX25519:         {name: KEMX25519, class: classClassical, kem: hpke.DHKEM(ecdh.X25519()), kdf: hpke.HKDFSHA256(), aead: hpke.AES256GCM()},
	KEMMLKEM768X25519: {name: KEMMLKEM768X25519, class: classHybrid, kem: hpke.MLKEM768X25519(), kdf: hpke.HKDFSHA256(), aead: hpke.AES256GCM()},
	KEMMLKEM768P256:   {name: KEMMLKEM768P256, class: classHybrid, kem: hpke.MLKEM768P256(), kdf: hpke.HKDFSHA256(), aead: hpke.AES256GCM(), fipsApproved: true},
	KEMMLKEM1024P384:  {name: KEMMLKEM1024P384, class: classHybrid, kem: hpke.MLKEM1024P384(), kdf: hpke.HKDFSHA384(), aead: hpke.AES256GCM(), fipsApproved: true},
	KEMMLKEM768:       {name: KEMMLKEM768, class: classPostQuantum, kem: hpke.MLKEM768(), kdf: hpke.HKDFSHA256(), aead: hpke.AES256GCM(), fipsApproved: true},
	KEMMLKEM1024:      {name: KEMMLKEM1024, class: classPostQuantum, kem: hpke.MLKEM1024(), kdf: hpke.HKDFSHA384(), aead: hpke.AES256GCM(), fipsApproved: true},
}

// UnsupportedKEMError is returned when a KEM name is not in the registry.
type UnsupportedKEMError struct {
	// Name is the KEM name that was asked for.
	Name string
}

// Error returns a human-readable description.
func (e *UnsupportedKEMError) Error() string {
	return "keydelivery: unsupported KEM " + `"` + e.Name + `"`
}

// UnsupportedRecipientKeyError is returned when a public or private key cannot
// be used with any registered KEM (for example an RSA or Ed25519 key, or an
// ECDSA key on an unregistered curve).
type UnsupportedRecipientKeyError struct {
	// Reason says what was wrong with the key.
	Reason string
}

// Error returns a human-readable description.
func (e *UnsupportedRecipientKeyError) Error() string {
	return "keydelivery: key is not usable with any registered KEM: " + e.Reason
}

// KEMKeyMismatchError is returned when a key belongs to a different KEM than
// the suite asked to use it.
type KEMKeyMismatchError struct {
	// Suite is the suite the operation ran under.
	Suite string
}

// Error returns a human-readable description.
func (e *KEMKeyMismatchError) Error() string {
	return "keydelivery: key does not belong to KEM " + e.Suite
}

// LookupSuite returns the suite registered under name. In FIPS mode a suite
// that is not FIPS 140-3 approved is refused with SuiteNotApprovedError, so
// no share-holder envelope or node key delivery is ever built on it.
func LookupSuite(name string) (*Suite, error) {
	s, ok := suites[name]
	if !ok {
		return nil, &UnsupportedKEMError{Name: name}
	}
	if !s.fipsApproved && fipsMode() {
		return nil, &SuiteNotApprovedError{Name: name}
	}
	return s, nil
}

// SuiteNames returns every registered suite name in lexicographic order.
func SuiteNames() []string {
	names := make([]string, 0, len(suites))
	for n := range suites {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Name returns the suite's name.
func (s *Suite) Name() string { return s.name }

// PublicKey deserializes a recipient public key in this suite's KEM encoding
// (RFC 9180 SerializePublicKey), rejecting malformed input.
func (s *Suite) PublicKey(raw []byte) (hpke.PublicKey, error) {
	if len(raw) == 0 {
		return nil, ErrNilRecipientKey
	}
	pk, err := s.kem.NewPublicKey(raw)
	if err != nil {
		return nil, &UnsupportedRecipientKeyError{Reason: err.Error()}
	}
	return pk, nil
}

// PrivateKey deserializes a private key in this suite's KEM encoding (RFC 9180
// SerializePrivateKey).
func (s *Suite) PrivateKey(raw []byte) (hpke.PrivateKey, error) {
	if len(raw) == 0 {
		return nil, ErrNilRecipientKey
	}
	sk, err := s.kem.NewPrivateKey(raw)
	if err != nil {
		return nil, &UnsupportedRecipientKeyError{Reason: err.Error()}
	}
	return sk, nil
}

// GenerateKey generates a fresh key pair for this suite.
func (s *Suite) GenerateKey() (hpke.PrivateKey, error) {
	return s.kem.GenerateKey()
}

// Seal HPKE-seals plaintext to the recipient public key raw (this suite's KEM
// encoding) under info, returning enc ‖ ciphertext. The caller owns plaintext.
func (s *Suite) Seal(raw, info, plaintext []byte) ([]byte, error) {
	if len(plaintext) == 0 {
		return nil, ErrEmptyPlaintext
	}
	pk, err := s.PublicKey(raw)
	if err != nil {
		return nil, err
	}
	return hpke.Seal(pk, s.kdf, s.aead, info, plaintext)
}

// Open decrypts a payload produced by Seal. Every failure after the key check
// is ErrDecrypt, deliberately opaque. The caller owns and must wipe the
// returned plaintext.
func (s *Suite) Open(sk hpke.PrivateKey, info, payload []byte) ([]byte, error) {
	if sk == nil {
		return nil, ErrNilRecipientKey
	}
	if sk.KEM().ID() != s.kem.ID() {
		return nil, &KEMKeyMismatchError{Suite: s.name}
	}
	pt, err := hpke.Open(sk, s.kdf, s.aead, info, payload)
	if err != nil {
		return nil, ErrDecrypt
	}
	return pt, nil
}

// RecipientFromPublicKey maps a crypto.PublicKey onto the registered suite
// that can seal to it and returns the key in that suite's encoding. ECDSA and
// ECDH keys on P-256 or P-384, and ECDH X25519 keys, are accepted; everything
// else (RSA, Ed25519, other curves) is refused with
// UnsupportedRecipientKeyError. An ML-KEM or hybrid key is not mapped: it is
// enrolled by its suite name and raw encoding instead.
func RecipientFromPublicKey(pub crypto.PublicKey) (string, []byte, error) {
	var ek *ecdh.PublicKey
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		converted, err := k.ECDH()
		if err != nil {
			return "", nil, &UnsupportedRecipientKeyError{Reason: err.Error()}
		}
		ek = converted
	case *ecdh.PublicKey:
		ek = k
	default:
		return "", nil, &UnsupportedRecipientKeyError{Reason: "key type has no registered KEM"}
	}
	name, err := suiteForCurve(ek.Curve())
	if err != nil {
		return "", nil, err
	}
	if _, err := LookupSuite(name); err != nil {
		return "", nil, err
	}
	return name, ek.Bytes(), nil
}

// RecipientFromPKIX parses a DER SubjectPublicKeyInfo and maps it as
// RecipientFromPublicKey does.
func RecipientFromPKIX(der []byte) (string, []byte, error) {
	pub, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return "", nil, &UnsupportedRecipientKeyError{Reason: err.Error()}
	}
	return RecipientFromPublicKey(pub)
}

// Decrypter is the receiving half of an HPKE exchange: the key that opens a
// payload sealed to its public key. It is an hpke.PrivateKey, which the
// standard library builds from software keys or from opaque, device-held
// key halves (see NewDecrypter), so opening never requires the private key
// in this process.
type Decrypter = hpke.PrivateKey

// PrivateKeyFor converts an ECDSA or ECDH private key to a Decrypter of the
// named suite, refusing a key that belongs to a different KEM. Any
// ecdh.KeyExchanger is accepted, so a device-held ECDH key opens envelopes
// without its scalar ever being exported.
func PrivateKeyFor(name string, priv crypto.PrivateKey) (Decrypter, error) {
	var kx ecdh.KeyExchanger
	switch k := priv.(type) {
	case *ecdsa.PrivateKey:
		converted, cerr := k.ECDH()
		if cerr != nil {
			return nil, &UnsupportedRecipientKeyError{Reason: cerr.Error()}
		}
		kx = converted
	case ecdh.KeyExchanger:
		kx = k
	default:
		return nil, &UnsupportedRecipientKeyError{Reason: "key type has no registered KEM"}
	}
	return NewDecrypter(name, kx, nil)
}

// NewDecrypter builds the Decrypter of the named suite from opaque key
// halves. A classical suite takes only kx, the key exchange on the suite's
// curve; an ML-KEM suite takes only pq, the decapsulation key; a hybrid suite
// takes both. Each half may be backed by a hardware module: the operation is
// sent to the device and no private key is ever in hand. A key of another KEM
// is refused.
func NewDecrypter(name string, kx ecdh.KeyExchanger, pq crypto.Decapsulator) (Decrypter, error) {
	s, err := LookupSuite(name)
	if err != nil {
		return nil, err
	}
	switch s.class {
	case classPostQuantum:
		return s.mlkemDecrypter(kx, pq)
	case classHybrid:
		return s.hybridDecrypter(kx, pq)
	default:
		return s.dhkemDecrypter(kx, pq)
	}
}

// dhkemDecrypter builds the Decrypter of a classical suite.
func (s *Suite) dhkemDecrypter(kx ecdh.KeyExchanger, pq crypto.Decapsulator) (Decrypter, error) {
	if kx == nil {
		return nil, ErrNilRecipientKey
	}
	curveSuite, err := suiteForCurve(kx.Curve())
	if err != nil {
		return nil, err
	}
	if curveSuite != s.name || pq != nil {
		return nil, &KEMKeyMismatchError{Suite: s.name}
	}
	return hpke.NewDHKEMPrivateKey(kx)
}

// hybridDecrypter builds the Decrypter of a hybrid suite.
func (s *Suite) hybridDecrypter(kx ecdh.KeyExchanger, pq crypto.Decapsulator) (Decrypter, error) {
	if kx == nil {
		return nil, ErrNilRecipientKey
	}
	if pq == nil {
		return nil, &KEMKeyMismatchError{Suite: s.name}
	}
	return s.ownDecrypter(hpke.NewHybridPrivateKey(pq, kx))
}

// mlkemDecrypter builds the Decrypter of an ML-KEM suite.
func (s *Suite) mlkemDecrypter(kx ecdh.KeyExchanger, pq crypto.Decapsulator) (Decrypter, error) {
	if kx != nil {
		return nil, &KEMKeyMismatchError{Suite: s.name}
	}
	if pq == nil {
		return nil, ErrNilRecipientKey
	}
	return s.ownDecrypter(hpke.NewMLKEMPrivateKey(pq))
}

// ownDecrypter admits a key crypto/hpke built only if it is of this suite's
// KEM. crypto/hpke picks the KEM from the key halves and fails when they form
// none it knows, so a failure is a key of another KEM as well.
func (s *Suite) ownDecrypter(dec hpke.PrivateKey, err error) (Decrypter, error) {
	if err != nil || dec.KEM().ID() != s.kem.ID() {
		return nil, &KEMKeyMismatchError{Suite: s.name}
	}
	return dec, nil
}

// suiteForCurve maps an ECDH curve onto its registered DHKEM suite name.
func suiteForCurve(c ecdh.Curve) (string, error) {
	switch c {
	case ecdh.P256():
		return KEMP256, nil
	case ecdh.P384():
		return KEMP384, nil
	case ecdh.X25519():
		return KEMX25519, nil
	default:
		return "", &UnsupportedRecipientKeyError{Reason: "curve has no registered DHKEM"}
	}
}
