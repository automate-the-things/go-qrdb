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

package ceremony

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"io"
	"testing"
)

// deviceSigner stands in for a key held on a device (TPM, PKCS#11, cloud
// KMS): it offers its public key and signs, and nothing else. It is not an
// *ecdsa.PrivateKey, so no code path can marshal its private half, and a
// test that succeeds with it proves the key bytes were never needed.
type deviceSigner struct {
	key *ecdsa.PrivateKey
}

var _ crypto.Signer = deviceSigner{}

func newDeviceSigner(t *testing.T) deviceSigner {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate device key: %v", err)
	}
	return deviceSigner{key: key}
}

func (s deviceSigner) Public() crypto.PublicKey { return s.key.Public() }

func (s deviceSigner) Sign(r io.Reader, digest []byte, opts crypto.SignerOpts) ([]byte, error) {
	return s.key.Sign(r, digest, opts)
}

// The premise the device tests rest on: the signer's private half cannot be
// exported.
func TestDeviceSigner_KeyNotExportable(t *testing.T) {
	if _, err := x509.MarshalPKCS8PrivateKey(newDeviceSigner(t)); err == nil {
		t.Fatal("deviceSigner private key marshalled; it must be opaque")
	}
}
