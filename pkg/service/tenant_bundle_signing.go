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

package service

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// A tenant bundle is signed by the exporting deployment. Its signer has one
// classical key (Ed25519 or ECDSA P-256), one ML-DSA key, or, by default, one
// of each; each key signs the same message. Import accepts a bundle only when
// its signer is in the importing deployment's trust set and every one of the
// signer's signatures verifies.
//
// A signer's public form names the algorithm of each of its keys beside the
// key. The trust set holds that form, so it says which algorithms a signer's
// bundles are accepted with: verification takes the algorithms from the trust
// set and never from the bundle.
//
// The signed message is the manifest's additional data (every header field,
// the wrapped data key and the names of the key-wrap and content algorithms
// included), the sealed manifest, and the signer's public form. The manifest
// carries each database's digest, so the signature covers every byte of the
// bundle.

const (
	// tenantBundleSignatureContext is the domain label of the signed message.
	tenantBundleSignatureContext = "qrdb-tenant-bundle-signature-v1"

	// tenantBundleKeyFileLimit bounds what is read of a key file.
	tenantBundleKeyFileLimit = 16 << 10

	// tenantBundleSignerKeys is the most keys one signer has.
	tenantBundleSignerKeys = 2
)

// The PEM headers of a key file, and the algorithm classes a file's Class
// header states. A file without that header is hybrid.
const (
	tenantBundleAlgorithmHeader = "Algorithm"
	tenantBundleClassHeader     = "Class"

	tenantBundleClassical   = "classical"
	tenantBundleHybrid      = "hybrid"
	tenantBundlePostQuantum = "post-quantum"
)

// tenantBundleKey is one public key of a signer.
type tenantBundleKey struct {
	algorithm string
	der       []byte // PKIX
}

// tenantBundleKeyAlgorithm names the signature algorithm of pub, and reports
// whether it is a post-quantum one. The name is empty for a key no bundle is
// signed with.
func tenantBundleKeyAlgorithm(pub crypto.PublicKey) (name string, postQuantum bool) {
	switch k := pub.(type) {
	case ed25519.PublicKey:
		return string(vlog.SignatureEd25519), false
	case *ecdsa.PublicKey:
		if k.Curve == elliptic.P256() {
			return string(vlog.SignatureECDSAP256SHA256), false
		}
	case *mldsa.PublicKey:
		return strings.ToLower(k.Parameters().String()), true
	}
	return "", false
}

// encodeTenantBundleKeys returns the public form of the signer that holds
// pubs, and the signer's algorithm class. The form is, for each key, the
// length-prefixed name of its algorithm and its length-prefixed PKIX DER. Only
// a classical key, an ML-DSA key, or a classical key followed by an ML-DSA key
// make a signer.
func encodeTenantBundleKeys(pubs []crypto.PublicKey) (form []byte, class string, err error) {
	var buf bytes.Buffer
	for i, pub := range pubs {
		name, postQuantum := tenantBundleKeyAlgorithm(pub)
		switch {
		case name == "":
			return nil, "", &TenantBundleKeyError{Reason: "a key is not an Ed25519, ECDSA P-256 or ML-DSA key"}
		case i == 0 && !postQuantum:
			class = tenantBundleClassical
		case i == 0:
			class = tenantBundlePostQuantum
		case i == 1 && class == tenantBundleClassical && postQuantum:
			class = tenantBundleHybrid
		default:
			return nil, "", &TenantBundleKeyError{Reason: "two keys must be a classical key followed by an ML-DSA key"}
		}
		der, err := x509.MarshalPKIXPublicKey(pub)
		if err != nil {
			return nil, "", &TenantBundleKeyError{Reason: "a public key cannot be encoded", Err: err}
		}
		writeLenPrefixed(&buf, []byte(name))
		writeLenPrefixed(&buf, der)
	}
	if class == "" {
		return nil, "", &TenantBundleKeyError{Reason: "a signer needs a key"}
	}
	return buf.Bytes(), class, nil
}

// splitTenantBundleList returns the length-prefixed fields data consists of,
// or nil when it is not a sequence of at most limit of them.
func splitTenantBundleList(data []byte, limit int) [][]byte {
	r := &tenantBundleReader{data: data}
	var fields [][]byte
	for len(r.data) > 0 {
		field := r.field("list entry")
		if r.err != nil || len(fields) == limit {
			return nil
		}
		fields = append(fields, field)
	}
	return fields
}

// decodeTenantBundleKeys returns the keys of a signer's public form, or nil
// when form is not one. It does not parse the keys.
func decodeTenantBundleKeys(form []byte) []tenantBundleKey {
	fields := splitTenantBundleList(form, 2*tenantBundleSignerKeys)
	if len(fields)%2 != 0 {
		return nil
	}
	keys := make([]tenantBundleKey, 0, tenantBundleSignerKeys)
	for pair := range slices.Chunk(fields, 2) {
		keys = append(keys, tenantBundleKey{algorithm: string(pair[0]), der: pair[1]})
	}
	return keys
}

// tenantBundleKeyNames joins the algorithm names of a signer's keys.
func tenantBundleKeyNames(keys []tenantBundleKey) string {
	names := make([]string, 0, len(keys))
	for _, k := range keys {
		names = append(names, k.algorithm)
	}
	return strings.Join(names, "+")
}

// verify reports whether sig is the key's signature over msg under the
// algorithm the key is named with.
func (k tenantBundleKey) verify(msg, sig []byte) bool {
	parsed, err := x509.ParsePKIXPublicKey(k.der)
	if err != nil {
		return false
	}
	if name, _ := tenantBundleKeyAlgorithm(parsed); name == "" || name != k.algorithm {
		return false
	}
	switch pub := parsed.(type) {
	case ed25519.PublicKey:
		return ed25519.Verify(pub, msg, sig)
	case *ecdsa.PublicKey:
		digest := sha256.Sum256(msg)
		return ecdsa.VerifyASN1(pub, digest[:], sig)
	case *mldsa.PublicKey:
		return mldsa.Verify(pub, msg, sig, nil) == nil
	}
	return false
}

// TenantBundleSigner is the exporting deployment's tenant bundle signing key,
// or its pair of keys. It never leaves the deployment's configuration: a
// bundle carries only its public form.
type TenantBundleSigner struct {
	keys []crypto.Signer
	pub  []byte
}

// newTenantBundleSigner returns the signer that holds keys, a classical key
// before an ML-DSA one.
func newTenantBundleSigner(keys ...crypto.Signer) (*TenantBundleSigner, error) {
	pubs := make([]crypto.PublicKey, 0, len(keys))
	for _, key := range keys {
		pubs = append(pubs, key.Public())
	}
	form, _, err := encodeTenantBundleKeys(pubs)
	if err != nil {
		return nil, err
	}
	return &TenantBundleSigner{keys: keys, pub: form}, nil
}

// PublicKey returns the signer's public form, which an importing deployment
// puts in its trust set: the name of the algorithm and the PKIX DER of each of
// its keys, each length-prefixed.
func (s *TenantBundleSigner) PublicKey() []byte {
	return bytes.Clone(s.pub)
}

// sign returns the signature of each of the signer's keys over msg, in the
// order of the public form, each length-prefixed.
func (s *TenantBundleSigner) sign(msg []byte) ([]byte, error) {
	var buf bytes.Buffer
	for _, key := range s.keys {
		input, opts := msg, crypto.Hash(0)
		if _, ok := key.Public().(*ecdsa.PublicKey); ok {
			digest := sha256.Sum256(msg)
			input, opts = digest[:], crypto.SHA256
		}
		sig, err := key.Sign(rand.Reader, input, opts)
		if err != nil {
			return nil, &TenantBundleKeyError{Reason: "the signing key cannot sign", Err: err}
		}
		writeLenPrefixed(&buf, sig)
	}
	return buf.Bytes(), nil
}

// verifyTenantBundleSignature reports whether signature holds, for every key
// of the signer whose public form is form, that key's signature over msg, and
// nothing more.
func verifyTenantBundleSignature(form, msg, signature []byte) bool {
	keys := decodeTenantBundleKeys(form)
	sigs := splitTenantBundleList(signature, tenantBundleSignerKeys)
	if len(keys) == 0 || len(sigs) != len(keys) {
		return false
	}
	for i, key := range keys {
		if !key.verify(msg, sigs[i]) {
			return false
		}
	}
	return true
}

// buildTenantBundleSignedMessage is the message a bundle's signature covers.
func buildTenantBundleSignedMessage(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(tenantBundleSignatureContext))
	writeLenPrefixed(&buf, buildTenantManifestAAD(b))
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	return buf.Bytes()
}

// WithTenantBundleSigning configures tenant bundle signing: signer signs every
// bundle ExportTenant writes (nil refuses every export), and ImportTenant
// accepts only a bundle signed by a key in trusted, each as PublicKey returns
// it (empty refuses every import).
func WithTenantBundleSigning(signer *TenantBundleSigner, trusted [][]byte) BackupServiceOption {
	return func(s *BackupService) {
		s.bundleSigner = signer
		s.bundleTrust = make([][]byte, 0, len(trusted))
		for _, pub := range trusted {
			s.bundleTrust = append(s.bundleTrust, bytes.Clone(pub))
		}
	}
}

// LoadTenantBundleSigning reads the signing key and the trusted public keys
// from files inside keyDir. Each name is a bare file name, never a path. The
// signing key file holds PKCS #8 "PRIVATE KEY" PEM blocks, and each trust file
// the PKIX "PUBLIC KEY" blocks of one signer: a classical key (Ed25519 or
// ECDSA P-256) followed by an ML-DSA key. Each block names its key's algorithm
// in an Algorithm header. A file with one key alone states so in a Class
// header, "classical" or "post-quantum". An empty signingKey leaves the signer
// nil; no trust names leaves the trust set empty.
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

	var signer *TenantBundleSigner
	if signingKey != "" {
		var keys []crypto.Signer
		_, err := loadTenantBundleKeys(root, signingKey, "PRIVATE KEY", func(der []byte) (crypto.PublicKey, error) {
			// The parser's error is dropped: it describes secret bytes.
			parsed, _ := x509.ParsePKCS8PrivateKey(der)
			key, ok := parsed.(crypto.Signer)
			if !ok {
				return nil, nil
			}
			keys = append(keys, key)
			return key.Public(), nil
		})
		if err != nil {
			return nil, nil, err
		}
		if signer, err = newTenantBundleSigner(keys...); err != nil {
			return nil, nil, err
		}
	}
	trusted := make([][]byte, 0, len(trust))
	for _, name := range trust {
		form, err := loadTenantBundleKeys(root, name, "PUBLIC KEY", func(der []byte) (crypto.PublicKey, error) {
			return x509.ParsePKIXPublicKey(der)
		})
		if err != nil {
			return nil, nil, err
		}
		trusted = append(trusted, form)
	}
	return signer, trusted, nil
}

// tenantBundleKeyFileError refuses the key file name.
func tenantBundleKeyFileError(name, reason string, err error) error {
	return &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " " + reason, Err: err}
}

// loadTenantBundleKeys returns the public form of the signer whose keys the
// file name inside root holds, each in a PEM block of type blockType that
// parse reads. It refuses a file whose Algorithm and Class headers are not
// those of its keys.
func loadTenantBundleKeys(root *os.Root, name, blockType string, parse func(der []byte) (crypto.PublicKey, error)) ([]byte, error) {
	blocks, err := readTenantBundleKeyFile(root, name, blockType)
	if err != nil {
		return nil, err
	}
	pubs := make([]crypto.PublicKey, 0, len(blocks))
	for _, block := range blocks {
		pub, err := parse(block.Bytes)
		if err != nil {
			return nil, tenantBundleKeyFileError(name, "does not hold a public key", err)
		}
		algorithm, _ := tenantBundleKeyAlgorithm(pub)
		if algorithm == "" {
			return nil, tenantBundleKeyFileError(name, "holds a "+blockType+" block without an Ed25519, ECDSA P-256 or ML-DSA key", nil)
		}
		if named := block.Headers[tenantBundleAlgorithmHeader]; named != algorithm {
			return nil, tenantBundleKeyFileError(name, "names the algorithm "+strconv.Quote(named)+" for a key of the algorithm "+algorithm, nil)
		}
		pubs = append(pubs, pub)
	}
	form, class, err := encodeTenantBundleKeys(pubs)
	if err != nil {
		return nil, tenantBundleKeyFileError(name, "does not hold a signer's keys", err)
	}
	for i, block := range blocks {
		stated, ok := block.Headers[tenantBundleClassHeader]
		if !ok && i == 0 {
			stated, ok = tenantBundleHybrid, true
		}
		if ok && stated != class {
			return nil, tenantBundleKeyFileError(name, "is of the algorithm class "+strconv.Quote(stated)+" and holds the keys of a "+class+" signer", nil)
		}
	}
	return form, nil
}

// readTenantBundleKeyFile returns the PEM blocks of the regular file name
// inside root: one or two, all of type blockType, with nothing after them.
func readTenantBundleKeyFile(root *os.Root, name, blockType string) ([]*pem.Block, error) {
	refuse := func(reason string, err error) error {
		return tenantBundleKeyFileError(name, reason, err)
	}
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return nil, refuse("is not a bare file name", nil)
	}
	// Checked before the open: opening a named pipe waits for its writer.
	info, err := root.Stat(name)
	if err != nil {
		return nil, refuse("cannot be read", err)
	}
	if !info.Mode().IsRegular() {
		return nil, refuse("is not a regular file", nil)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, refuse("cannot be read", err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, tenantBundleKeyFileLimit+1))
	if err != nil {
		return nil, refuse("cannot be read", err)
	}
	if len(data) > tenantBundleKeyFileLimit {
		return nil, refuse("is larger than a key file", nil)
	}
	var blocks []*pem.Block
	for rest := data; len(blocks) == 0 || len(bytes.TrimSpace(rest)) != 0; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil || block.Type != blockType || len(blocks) == tenantBundleSignerKeys {
			return nil, refuse("is not one or two "+blockType+" PEM blocks", nil)
		}
		blocks = append(blocks, block)
	}
	return blocks, nil
}

// checkTenantBundleSignature refuses b unless its signer is in the trust set
// and each of the signer's signatures verifies.
func (s *BackupService) checkTenantBundleSignature(b *TenantBundle) error {
	if len(b.Signature) == 0 || len(b.SignerPublicKey) == 0 {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleUnsigned}
	}
	msg := buildTenantBundleSignedMessage(b)
	for _, form := range s.bundleTrust {
		if !bytes.Equal(form, b.SignerPublicKey) {
			continue
		}
		if !verifyTenantBundleSignature(form, msg, b.Signature) {
			return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleBadSignature}
		}
		return nil
	}
	return s.refuseTenantBundleSigner(b, msg)
}

// refuseTenantBundleSigner says why b, whose signer is not in the trust set,
// is refused. A signer that shares a key with a trusted one is that signer
// under changed names, whose signature does not verify, or that signer signing
// with algorithms the trust set does not list for it.
func (s *BackupService) refuseTenantBundleSigner(b *TenantBundle, msg []byte) error {
	signer := decodeTenantBundleKeys(b.SignerPublicKey)
	sigs := splitTenantBundleList(b.Signature, tenantBundleSignerKeys)
	for _, form := range s.bundleTrust {
		trusted := decodeTenantBundleKeys(form)
		for i, key := range signer {
			at := slices.IndexFunc(trusted, func(k tenantBundleKey) bool { return bytes.Equal(k.der, key.der) })
			if at < 0 {
				continue
			}
			if i >= len(sigs) || !trusted[at].verify(msg, sigs[i]) {
				return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleBadSignature}
			}
			if names := tenantBundleKeyNames(signer); names != tenantBundleKeyNames(trusted) {
				return &TenantBundleAlgorithmError{BundleID: b.BundleID, Use: tenantBundleSignatureUse, Algorithm: names}
			}
		}
	}
	return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleUntrustedSigner}
}

// Reasons a TenantBundleSignatureError gives.
const (
	tenantBundleUnsigned        = "the bundle is not signed"
	tenantBundleUntrustedSigner = "the bundle's signer is not in the trust set"
	tenantBundleBadSignature    = "the bundle's signature does not verify"
)

// TenantBundleSignatureError refuses an import whose bundle is unsigned, is
// signed by a signer outside the trust set, or carries a signature that does not
// verify. Nothing is written.
type TenantBundleSignatureError struct {
	BundleID string
	Reason   string
}

func (e *TenantBundleSignatureError) Error() string {
	return "service: tenant bundle " + strconv.Quote(e.BundleID) + " refused: " + e.Reason
}

// What a bundle's algorithm is for, as a TenantBundleAlgorithmError names it.
const (
	tenantBundleSignatureUse = "signature"
	tenantBundleKeyWrapUse   = "key wrap"
	tenantBundleContentUse   = "content encryption"
)

// TenantBundleAlgorithmError refuses a tenant bundle over the algorithm it
// names for Use. An import refuses an algorithm this deployment does not
// accept: a signature with other algorithms than the trust set lists for the
// signer, a key wrap other than the one the bundle's key-wrap provider uses
// here, or a content encryption this build does not have. An export, which has
// no Algorithm to give, refuses a key-wrap provider that does not name its
// own. Nothing is written.
type TenantBundleAlgorithmError struct {
	BundleID  string
	Use       string
	Algorithm string
}

func (e *TenantBundleAlgorithmError) Error() string {
	if e.Algorithm == "" {
		return "service: a tenant bundle names its " + e.Use + " algorithm, and the key-wrap provider does not name one"
	}
	return "service: tenant bundle " + strconv.Quote(e.BundleID) + " refused: the " + e.Use + " algorithm " + strconv.Quote(e.Algorithm) + " is not allowed"
}

// TenantExportSigningKeyRequiredError refuses an export on a deployment with
// no tenant bundle signing key configured.
type TenantExportSigningKeyRequiredError struct{}

func (e *TenantExportSigningKeyRequiredError) Error() string {
	return "service: a tenant export needs a tenant bundle signing key in the server configuration"
}

// TenantBundleKeyError reports a tenant bundle signing key or trusted public
// key that cannot be loaded. It never carries key bytes.
type TenantBundleKeyError struct {
	Reason string
	Err    error
}

func (e *TenantBundleKeyError) Error() string {
	msg := "service: tenant bundle key: " + e.Reason
	if e.Err == nil {
		return msg
	}
	// Only the cause of a file error: its path names the key directory.
	var pathErr *os.PathError
	if errors.As(e.Err, &pathErr) {
		return msg + ": " + pathErr.Err.Error()
	}
	return msg + ": " + e.Err.Error()
}

func (e *TenantBundleKeyError) Unwrap() error { return e.Err }
