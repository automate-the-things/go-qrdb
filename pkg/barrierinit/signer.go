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

package barrierinit

import (
	"bytes"
	"crypto"
	"crypto/x509"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// Signed is the signer half of one epoch of a signed, numbered record a
// barrier owner writes: an InitStatement, or a tenant's placement policy
// (pkg/placementpolicy). Every such record is signed through the same chain,
// so CheckSigner is the one place that chain is judged.
type Signed struct {
	// Epoch is the record's epoch: 1 is signed by the pending first admin, or
	// by the platform under platform custody; a later one under a
	// certificate.
	Epoch uint64
	// IssuedAt is the record's signed issue time, in whole seconds since the
	// Unix epoch; a certificate is validated at it.
	IssuedAt int64
	// SPKI is the DER SubjectPublicKeyInfo of the signing key.
	SPKI []byte
	// Certificate is the signer's DER certificate; empty for a first admin.
	Certificate []byte
	// Message is the exact encoding the signature covers.
	Message []byte
	// Signature is SPKI's signature over Message.
	Signature []byte
	// AcceptedAt, when set, is the trusted time a new record is accepted for
	// writing at: the certificate and its chain must then be valid at it as
	// well as at IssuedAt, which the signer supplies. Zero verifies a record
	// already accepted, at its issue time only, so it stays verifiable after
	// its certificate expires.
	AcceptedAt time.Time
}

// SignerError is CheckSigner's refusal: the Reason the owner's chain does not
// vouch for the record, and the underlying parse or chain failure when there
// is one. A record's own error type carries the same Reason.
type SignerError struct {
	Reason Reason
	Err    error
}

func (e *SignerError) Error() string {
	msg := "barrierinit: signer refused: " + string(e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *SignerError) Unwrap() error { return e.Err }

// CheckSigner reports whether sg was signed by the owner a anchors: at epoch 1
// the pending first admin, later a key certified by the owner's CA -- or by
// the cluster CA, when a.Platform is set because the owner chose platform
// custody. A certified epoch 1 is the platform's and verifies only against
// a.Platform, never the owner's CA, and is refused outright for an owner who
// keeps custody. A record issued after a.At is refused, with no allowance for
// clock skew. Every refusal is a *SignerError; sg's other fields are the
// caller's to check first.
func CheckSigner(sg Signed, a Anchors) error {
	at := a.At
	if at.IsZero() {
		at = time.Now()
	}
	issued := time.Unix(sg.IssuedAt, 0)
	if issued.After(at) {
		return &SignerError{Reason: ReasonIssuedInFuture}
	}
	parsed, err := x509.ParsePKIXPublicKey(sg.SPKI)
	if err != nil {
		return &SignerError{Reason: ReasonMalformedKey, Err: err}
	}
	signer := certifiedSigned
	switch {
	case sg.Epoch == 1 && len(sg.Certificate) > 0:
		// A certified epoch 1 is the platform's, signing for an owner who
		// chose platform custody: only the cluster CA vouches for it.
		if a.Platform == nil {
			return &SignerError{Reason: ReasonNoAnchor}
		}
		a.CA = nil
	case sg.Epoch == 1:
		signer = firstAdminSigned
	}
	if err := signer(sg, a, parsed); err != nil {
		return err
	}
	if !mtls.VerifyNonceSignature(parsed, sg.Message, sg.Signature) {
		return &SignerError{Reason: ReasonBadSignature}
	}
	return nil
}

// firstAdminSigned checks that the signing key is the pending first admin's.
func firstAdminSigned(_ Signed, a Anchors, pub crypto.PublicKey) *SignerError {
	if a.FirstAdmin == "" {
		return &SignerError{Reason: ReasonNoAnchor}
	}
	tp, err := user.PublicKeySPKIThumbprint(pub)
	if err != nil {
		return &SignerError{Reason: ReasonMalformedKey, Err: err}
	}
	if tp != a.FirstAdmin {
		return &SignerError{Reason: ReasonWrongSigner}
	}
	return nil
}

// certifiedSigned checks that the signing key is the subject of a client
// certificate that was valid at the record's issue time and chained then to
// the owner's CA, or to the cluster CA when the owner chose platform custody.
func certifiedSigned(sg Signed, a Anchors, _ crypto.PublicKey) *SignerError {
	if a.CA == nil && a.Platform == nil {
		return &SignerError{Reason: ReasonNoAnchor}
	}
	if len(sg.Certificate) == 0 {
		return &SignerError{Reason: ReasonUntrustedCertificate}
	}
	cert, err := x509.ParseCertificate(sg.Certificate)
	if err != nil {
		return &SignerError{Reason: ReasonUntrustedCertificate, Err: err}
	}
	issued := time.Unix(sg.IssuedAt, 0)
	if issued.Before(cert.NotBefore) || issued.After(cert.NotAfter) {
		return &SignerError{Reason: ReasonNotValidAtIssue}
	}
	var chainErr error
	for _, roots := range []*x509.CertPool{a.CA, a.Platform} {
		if roots == nil {
			continue
		}
		if _, chainErr = cert.Verify(x509.VerifyOptions{
			Roots:       roots,
			CurrentTime: issued,
			KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}); chainErr == nil {
			break
		}
	}
	if chainErr != nil {
		return &SignerError{Reason: ReasonUntrustedCertificate, Err: chainErr}
	}
	if err := validAtAcceptance(sg.AcceptedAt, cert, a); err != nil {
		return err
	}
	if !bytes.Equal(cert.RawSubjectPublicKeyInfo, sg.SPKI) {
		return &SignerError{Reason: ReasonWrongSigner}
	}
	return nil
}

// validAtAcceptance refuses, with ReasonNotValidAtAcceptance, a certificate
// that is outside its validity window at accepted, or whose chain to the
// anchors does not hold at accepted. A zero accepted checks nothing: the
// record was accepted before and verifies at its issue time.
func validAtAcceptance(accepted time.Time, cert *x509.Certificate, a Anchors) *SignerError {
	if accepted.IsZero() {
		return nil
	}
	if accepted.Before(cert.NotBefore) || accepted.After(cert.NotAfter) {
		return &SignerError{Reason: ReasonNotValidAtAcceptance}
	}
	var chainErr error
	for _, roots := range []*x509.CertPool{a.CA, a.Platform} {
		if roots == nil {
			continue
		}
		if _, chainErr = cert.Verify(x509.VerifyOptions{
			Roots:       roots,
			CurrentTime: accepted,
			KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}); chainErr == nil {
			return nil
		}
	}
	return &SignerError{Reason: ReasonNotValidAtAcceptance, Err: chainErr}
}
