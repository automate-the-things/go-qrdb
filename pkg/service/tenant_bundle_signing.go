package service

import (
	"bytes"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"errors"
	"os"
	"strconv"
	"strings"
)

// A tenant bundle is signed by the exporting deployment with a hybrid
// key: ML-DSA-65 (FIPS 204) and Ed25519 over the same message. Import
// accepts a bundle only when its signer's public key is in the importing
// deployment's trust set and BOTH signatures verify, so the bundle stays
// authentic while either scheme holds.
//
// The signed message is the manifest AAD (every header field, the wrapped
// DEK included), the sealed manifest, and the signer's public key. The
// manifest carries each database's digest, so the signature covers every
// byte of the bundle the manifest authenticates.

const (
	// tenantBundleSignatureContext is the ML-DSA context string and the
	// domain label of the signed message.
	tenantBundleSignatureContext = "qrdb-tenant-bundle-signature-v1"

	tenantBundleMLDSASeedSize = mldsa.PrivateKeySize
	// TenantBundleSigningKeySize is the size of an encoded signing key:
	// the ML-DSA-65 seed followed by the Ed25519 seed.
	TenantBundleSigningKeySize = tenantBundleMLDSASeedSize + ed25519.SeedSize
)

// tenantBundleMLDSAPublicKeySize is the size of an ML-DSA-65 public key.
var tenantBundleMLDSAPublicKeySize = len(mustTenantBundleMLDSAPublicKeySize())

func mustTenantBundleMLDSAPublicKeySize() []byte {
	sk, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), make([]byte, tenantBundleMLDSASeedSize))
	if err != nil {
		panic("service: ML-DSA-65 unavailable: " + err.Error())
	}
	return sk.PublicKey().Bytes()
}

// TenantBundleSigner is the exporting deployment's tenant bundle signing
// key. It never leaves the deployment's configuration: bundles carry only
// its public key.
type TenantBundleSigner struct {
	pq  *mldsa.PrivateKey
	ed  ed25519.PrivateKey
	pub []byte
}

// GenerateTenantBundleSigner returns a new signing key from crypto/rand.
func GenerateTenantBundleSigner() (*TenantBundleSigner, error) {
	seed := make([]byte, TenantBundleSigningKeySize)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	return ParseTenantBundleSigner(seed)
}

// ParseTenantBundleSigner decodes a signing key MarshalSigningKey encoded.
func ParseTenantBundleSigner(encoded []byte) (*TenantBundleSigner, error) {
	if len(encoded) != TenantBundleSigningKeySize {
		return nil, &TenantBundleKeyError{Reason: "a signing key is not " + strconv.Itoa(TenantBundleSigningKeySize) + " bytes"}
	}
	pq, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), encoded[:tenantBundleMLDSASeedSize])
	if err != nil {
		return nil, &TenantBundleKeyError{Reason: "the ML-DSA-65 half of the signing key is refused"}
	}
	ed := ed25519.NewKeyFromSeed(encoded[tenantBundleMLDSASeedSize:])
	edPub, ok := ed.Public().(ed25519.PublicKey)
	if !ok {
		return nil, &TenantBundleKeyError{Reason: "the Ed25519 half of the signing key has no Ed25519 public key"}
	}
	pub := append(pq.PublicKey().Bytes(), edPub...)
	return &TenantBundleSigner{pq: pq, ed: ed, pub: pub}, nil
}

// MarshalSigningKey encodes the signing key for the deployment's key
// file. The bytes are secret.
func (s *TenantBundleSigner) MarshalSigningKey() []byte {
	return append(append([]byte(nil), s.pq.Bytes()...), s.ed.Seed()...)
}

// PublicKey returns the hybrid public key an importing deployment puts in
// its trust set: the ML-DSA-65 public key followed by the Ed25519 one.
func (s *TenantBundleSigner) PublicKey() []byte {
	return append([]byte(nil), s.pub...)
}

// sign returns the hybrid signature over msg: ML-DSA-65, then Ed25519.
func (s *TenantBundleSigner) sign(msg []byte) ([]byte, error) {
	pq, err := s.pq.SignDeterministic(msg, &mldsa.Options{Context: tenantBundleSignatureContext})
	if err != nil {
		return nil, err
	}
	return append(pq, ed25519.Sign(s.ed, msg)...), nil
}

// ParseTenantBundlePublicKey checks that pub is a hybrid public key
// PublicKey returns.
func ParseTenantBundlePublicKey(pub []byte) error {
	if len(pub) != tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize {
		return &TenantBundleKeyError{Reason: "a trusted public key is not " + strconv.Itoa(tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize) + " bytes"}
	}
	if _, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize]); err != nil {
		return &TenantBundleKeyError{Reason: "the ML-DSA-65 half of a trusted public key is refused"}
	}
	return nil
}

// verifyTenantBundleSignature reports whether sig is pub's hybrid
// signature over msg. Both halves must verify.
func verifyTenantBundleSignature(pub, msg, sig []byte) bool {
	if ParseTenantBundlePublicKey(pub) != nil {
		return false
	}
	pq, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize])
	if err != nil || len(sig) <= ed25519.SignatureSize {
		return false
	}
	split := len(sig) - ed25519.SignatureSize
	if mldsa.Verify(pq, msg, sig[:split], &mldsa.Options{Context: tenantBundleSignatureContext}) != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub[tenantBundleMLDSAPublicKeySize:]), msg, sig[split:])
}

// buildTenantBundleSignedMessage is the message a bundle's signature
// covers.
func buildTenantBundleSignedMessage(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(tenantBundleSignatureContext))
	writeLenPrefixed(&buf, buildTenantManifestAAD(b))
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	return buf.Bytes()
}

// WithTenantBundleSigning configures tenant bundle signing: signer signs
// every bundle ExportTenant writes (nil refuses export), and ImportTenant
// accepts only bundles signed by a key in trusted (empty refuses every
// import).
func WithTenantBundleSigning(signer *TenantBundleSigner, trusted [][]byte) BackupServiceOption {
	return func(s *BackupService) {
		s.bundleSigner = signer
		s.bundleTrust = make([][]byte, 0, len(trusted))
		for _, pub := range trusted {
			s.bundleTrust = append(s.bundleTrust, append([]byte(nil), pub...))
		}
	}
}

// LoadTenantBundleSigning reads the signing key and the trusted public
// keys from files inside keyDir, confined via *os.Root like every other
// backup key reference: each name is a bare file name, never a path. An
// empty signingKey leaves export unconfigured; no trust names leaves the
// trust set empty.
func LoadTenantBundleSigning(keyDir, signingKey string, trust []string) (*TenantBundleSigner, [][]byte, error) {
	if signingKey == "" && len(trust) == 0 {
		return nil, nil, nil
	}
	if keyDir == "" {
		return nil, nil, &BackupKeyDirNotConfiguredError{}
	}
	root, err := os.OpenRoot(keyDir)
	if err != nil {
		return nil, nil, &TenantBundleKeyError{Reason: "the key directory cannot be opened", Err: err}
	}
	defer func() { _ = root.Close() }()
	read := func(name string) ([]byte, error) {
		if name == "" || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " is not a bare file name"}
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " cannot be read", Err: err}
		}
		return data, nil
	}
	var signer *TenantBundleSigner
	if signingKey != "" {
		data, err := read(signingKey)
		if err != nil {
			return nil, nil, err
		}
		if signer, err = ParseTenantBundleSigner(data); err != nil {
			return nil, nil, err
		}
	}
	trusted := make([][]byte, 0, len(trust))
	for _, name := range trust {
		pub, err := read(name)
		if err != nil {
			return nil, nil, err
		}
		if err := ParseTenantBundlePublicKey(pub); err != nil {
			return nil, nil, err
		}
		trusted = append(trusted, pub)
	}
	return signer, trusted, nil
}

// checkTenantBundleSignature refuses b unless its signer is trusted and
// its signature verifies.
func (s *BackupService) checkTenantBundleSignature(b *TenantBundle) error {
	if len(b.Signature) == 0 || len(b.SignerPublicKey) == 0 {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUnsigned}
	}
	trusted := false
	for _, pub := range s.bundleTrust {
		if bytes.Equal(pub, b.SignerPublicKey) {
			trusted = true
			break
		}
	}
	if !trusted {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUntrustedSigner}
	}
	if !verifyTenantBundleSignature(b.SignerPublicKey, buildTenantBundleSignedMessage(b), b.Signature) {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleBadSignature}
	}
	return nil
}

// Reasons a TenantBundleSignatureError gives.
const (
	TenantBundleUnsigned        = "the bundle is not signed"
	TenantBundleUntrustedSigner = "the bundle's signer is not in the trust set"
	TenantBundleBadSignature    = "the bundle's signature does not verify"
)

// TenantBundleSignatureError refuses an import whose bundle is unsigned,
// signed by a key outside the trust set, or carries a signature that does
// not verify. Nothing is written.
type TenantBundleSignatureError struct {
	BundleID string
	Reason   string
}

func (e *TenantBundleSignatureError) Error() string {
	return "service: tenant bundle " + e.BundleID + " refused: " + e.Reason
}

// TenantExportSigningKeyRequiredError refuses an export on a deployment
// with no tenant bundle signing key configured.
type TenantExportSigningKeyRequiredError struct{}

func (e *TenantExportSigningKeyRequiredError) Error() string {
	return "service: tenant export requires a tenant bundle signing key in the server configuration"
}

// TenantBundleKeyError reports a tenant bundle signing key or trusted
// public key that cannot be loaded. It never carries key bytes.
type TenantBundleKeyError struct {
	Reason string
	Err    error
}

func (e *TenantBundleKeyError) Error() string {
	msg := "service: tenant bundle key: " + e.Reason
	if e.Err != nil {
		var pathErr *os.PathError
		if errors.As(e.Err, &pathErr) {
			return msg + ": " + pathErr.Err.Error()
		}
		return msg + ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantBundleKeyError) Unwrap() error { return e.Err }
