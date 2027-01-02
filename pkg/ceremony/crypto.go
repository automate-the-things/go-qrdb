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
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
)

// computeSPKIPin computes the SPKI pin for a certificate by taking the
// SHA-256 hash of the DER-encoded SubjectPublicKeyInfo and returning
// the result as a standard base64 string.
func computeSPKIPin(cert *x509.Certificate) (string, error) {
	if cert == nil {
		return "", &SPKIPinError{Err: errors.New("certificate is nil")}
	}
	digest := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return base64.StdEncoding.EncodeToString(digest[:]), nil
}

// thumbprintsEqual compares two certificate thumbprints in constant time. An
// empty presented thumbprint never matches: a caller with no verified client
// certificate is not the enrolled holder.
func thumbprintsEqual(presented, enrolled string) bool {
	if presented == "" || enrolled == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(presented), []byte(enrolled)) == 1
}

// parsePublicKeyPEM parses a PKIX PUBLIC KEY block.
func parsePublicKeyPEM(pemStr string) (crypto.PublicKey, error) {
	block, _ := pem.Decode([]byte(pemStr))
	if block == nil {
		return nil, ErrInvalidPubKeyPEM
	}
	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	return pub, nil
}
