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
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
)

// A tenant bundle is signed by the exporting deployment with an Ed25519 key.
// Import accepts a bundle only when its signer's public key is in the
// importing deployment's trust set and the signature verifies.
//
// The signed message is the manifest's additional data (every header field,
// the wrapped data key included), the sealed manifest, and the signer's public
// key. The manifest carries each database's digest, so the signature covers
// every byte of the bundle.

const (
	// tenantBundleSignatureContext is the domain label of the signed message.
	tenantBundleSignatureContext = "qrdb-tenant-bundle-signature-v1"

	// tenantBundleKeyFileLimit bounds what is read of a key file.
	tenantBundleKeyFileLimit = 16 << 10
)

// TenantBundleSigner is the exporting deployment's tenant bundle signing key.
// It never leaves the deployment's configuration: a bundle carries only its
// public key.
type TenantBundleSigner struct {
	key ed25519.PrivateKey
	pub []byte
}

// newTenantBundleSigner returns the signer that holds key.
func newTenantBundleSigner(key ed25519.PrivateKey) (*TenantBundleSigner, error) {
	pub, err := x509.MarshalPKIXPublicKey(key.Public())
	if err != nil {
		return nil, &TenantBundleKeyError{Reason: "the signing key's public half cannot be encoded", Err: err}
	}
	return &TenantBundleSigner{key: key, pub: pub}, nil
}

// PublicKey returns the public key an importing deployment puts in its trust
// set, as PKIX DER.
func (s *TenantBundleSigner) PublicKey() []byte {
	return bytes.Clone(s.pub)
}

// sign returns the signature over msg.
func (s *TenantBundleSigner) sign(msg []byte) []byte {
	return ed25519.Sign(s.key, msg)
}

// verifyTenantBundleSignature reports whether sig is pub's signature over msg.
func verifyTenantBundleSignature(pub, msg, sig []byte) bool {
	parsed, err := x509.ParsePKIXPublicKey(pub)
	if err != nil {
		return false
	}
	key, ok := parsed.(ed25519.PublicKey)
	return ok && ed25519.Verify(key, msg, sig)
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
// signing key is an Ed25519 key in one PKCS #8 "PRIVATE KEY" PEM block, a
// trusted key one PKIX "PUBLIC KEY" PEM block. An empty signingKey leaves the
// signer nil; no trust names leaves the trust set empty.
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
		der, err := readTenantBundleKeyFile(root, signingKey, "PRIVATE KEY")
		if err != nil {
			return nil, nil, err
		}
		// The parser's error is dropped: it describes secret bytes.
		parsed, _ := x509.ParsePKCS8PrivateKey(der)
		key, ok := parsed.(ed25519.PrivateKey)
		if !ok {
			return nil, nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(signingKey) + " does not hold an Ed25519 private key"}
		}
		if signer, err = newTenantBundleSigner(key); err != nil {
			return nil, nil, err
		}
	}
	trusted := make([][]byte, 0, len(trust))
	for _, name := range trust {
		der, err := readTenantBundleKeyFile(root, name, "PUBLIC KEY")
		if err != nil {
			return nil, nil, err
		}
		parsed, err := x509.ParsePKIXPublicKey(der)
		if err != nil {
			return nil, nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " does not hold a public key", Err: err}
		}
		if _, ok := parsed.(ed25519.PublicKey); !ok {
			return nil, nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " does not hold an Ed25519 public key"}
		}
		trusted = append(trusted, der)
	}
	return signer, trusted, nil
}

// readTenantBundleKeyFile returns the content of the one PEM block of type
// blockType in the regular file name inside root.
func readTenantBundleKeyFile(root *os.Root, name, blockType string) ([]byte, error) {
	refuse := func(reason string, err error) error {
		return &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " " + reason, Err: err}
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
	block, rest := pem.Decode(data)
	if block == nil || block.Type != blockType || len(bytes.TrimSpace(rest)) != 0 {
		return nil, refuse("is not one "+blockType+" PEM block", nil)
	}
	return block.Bytes, nil
}

// checkTenantBundleSignature refuses b unless its signer is trusted and its
// signature verifies.
func (s *BackupService) checkTenantBundleSignature(b *TenantBundle) error {
	if len(b.Signature) == 0 || len(b.SignerPublicKey) == 0 {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleUnsigned}
	}
	trusted := false
	for _, pub := range s.bundleTrust {
		if bytes.Equal(pub, b.SignerPublicKey) {
			trusted = true
			break
		}
	}
	if !trusted {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleUntrustedSigner}
	}
	if !verifyTenantBundleSignature(b.SignerPublicKey, buildTenantBundleSignedMessage(b), b.Signature) {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: tenantBundleBadSignature}
	}
	return nil
}

// Reasons a TenantBundleSignatureError gives.
const (
	tenantBundleUnsigned        = "the bundle is not signed"
	tenantBundleUntrustedSigner = "the bundle's signer is not in the trust set"
	tenantBundleBadSignature    = "the bundle's signature does not verify"
)

// TenantBundleSignatureError refuses an import whose bundle is unsigned, is
// signed by a key outside the trust set, or carries a signature that does not
// verify. Nothing is written.
type TenantBundleSignatureError struct {
	BundleID string
	Reason   string
}

func (e *TenantBundleSignatureError) Error() string {
	return "service: tenant bundle " + strconv.Quote(e.BundleID) + " refused: " + e.Reason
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
