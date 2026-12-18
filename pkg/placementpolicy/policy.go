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

// Package placementpolicy is a tenant's signed placement policy: which nodes
// may hold the tenant's Raft groups, a named set of member identities or a
// selector over attested node attributes with spread keys
// (docs/plans/2210.md, row serving-set-placement).
//
// The tenant signs its policy through the same chain as its barrier's init
// statement (barrierinit.CheckSigner): the pending first admin at epoch 1, a
// certificate of the tenant's own CA after that, and the platform only for a
// tenant that chose platform custody. The signature algorithm is a field of
// the signed bytes, checked against the cluster's allowed list before the
// signature is. A Book records the current policy under Prefix + tenant in the
// system store, claiming epoch 1 with a guarded create-if-absent and advancing
// later epochs with a guarded compare-and-set, so only the tenant's chain can
// create or replace its policy. The policy says which nodes; how many replicas
// a group has stays the system owner's quota.
package placementpolicy

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// messageContext domain-separates the signed encoding from every other
// message the same key signs (the barrier init statement, the init proof).
const messageContext = "qrdb-placement-policy-v1"

// MaxFieldLength bounds every variable-length field.
const MaxFieldLength = 16 << 10

// MaxEntries bounds Nodes, Selector and Spread each.
const MaxEntries = 1024

// MaxEncodedLength bounds an encoded policy.
const MaxEncodedLength = 256 << 10

// Algorithm names a signature algorithm, as the policy record carries it
// inside the signed bytes.
type Algorithm string

// The algorithms a policy can be signed with: the ones the signer chain
// verifies (mtls.VerifyNonceSignature).
const (
	// AlgorithmECDSASHA256 is ECDSA over SHA-256, the signature in ASN.1 form.
	AlgorithmECDSASHA256 Algorithm = "ecdsa-sha256"
	// AlgorithmRSAPKCS1v15SHA256 is RSA PKCS #1 v1.5 over SHA-256.
	AlgorithmRSAPKCS1v15SHA256 Algorithm = "rsa-pkcs1v15-sha256"
	// AlgorithmEd25519 is pure Ed25519.
	AlgorithmEd25519 Algorithm = "ed25519"
)

// DefaultAlgorithms is the allowed list of a cluster that configures none:
// every algorithm the signer chain verifies.
func DefaultAlgorithms() []Algorithm {
	return []Algorithm{AlgorithmECDSASHA256, AlgorithmRSAPKCS1v15SHA256, AlgorithmEd25519}
}

// AlgorithmFor returns the algorithm pub signs a policy with, and false for a
// key type the signer chain cannot verify.
func AlgorithmFor(pub crypto.PublicKey) (Algorithm, bool) {
	switch pub.(type) {
	case *ecdsa.PublicKey:
		return AlgorithmECDSASHA256, true
	case *rsa.PublicKey:
		return AlgorithmRSAPKCS1v15SHA256, true
	case ed25519.PublicKey:
		return AlgorithmEd25519, true
	default:
		return "", false
	}
}

// Policy is one epoch of a tenant's placement policy, signed by the tenant.
// Every field but Signature is covered by the signature. Exactly one of Nodes
// and Selector is set.
type Policy struct {
	// Tenant is the tenant whose Raft groups the policy places.
	Tenant string `json:"tenant"`
	// Epoch is 1 for the first policy and increases by one with every change.
	Epoch uint64 `json:"epoch"`
	// IssuedAt is when the policy was signed, in whole seconds since the Unix
	// epoch; a certified signer's certificate is validated at it.
	IssuedAt int64 `json:"issued_at"`
	// Algorithm is the signature algorithm, checked against the cluster's
	// allowed list before the signature is.
	Algorithm Algorithm `json:"algorithm"`
	// Nodes is the named serving set: member identities, never Raft
	// addresses, since an address can be given to another machine.
	Nodes []string `json:"nodes,omitempty"`
	// Selector admits a node whose attested attributes hold every key with
	// its value.
	Selector map[string]string `json:"selector,omitempty"`
	// Spread names attested attributes a group's replicas are spread across;
	// set only with Selector.
	Spread []string `json:"spread,omitempty"`
	// RequireAttestation admits a node only while the injected admission seam
	// admits it.
	RequireAttestation bool `json:"require_attestation,omitempty"`
	// SignerSPKI is the DER SubjectPublicKeyInfo of the signing key.
	SignerSPKI []byte `json:"signer_spki"`
	// SignerCertificate is the DER certificate a policy after epoch 1, or the
	// platform's epoch 1, is signed under.
	SignerCertificate []byte `json:"signer_certificate,omitempty"`
	// Signature is SignerSPKI's signature over Message.
	Signature []byte `json:"signature"`
}

// Trust is what a node verifies a policy against: the tenant's signer anchors,
// the same as its barrier's, and the cluster's allowed signature algorithms.
type Trust struct {
	barrierinit.Anchors
	// Algorithms is the cluster's allowed list; a policy signed with any other
	// algorithm is refused, and an empty list refuses every policy.
	Algorithms []Algorithm
}

// Message is the encoding the signature covers: the context, then every field
// but Signature, each byte or string field prefixed with its uint32
// big-endian length, each integer as a uint64 big-endian and each list with
// its uint32 count, the selector in key order, so no two policies share an
// encoding.
func (p Policy) Message() []byte {
	var msg []byte
	field := func(b []byte) {
		msg = binary.BigEndian.AppendUint32(msg, uint32(len(b)))
		msg = append(msg, b...)
	}
	count := func(n int) { msg = binary.BigEndian.AppendUint32(msg, uint32(n)) }
	field([]byte(messageContext))
	field([]byte(p.Tenant))
	msg = binary.BigEndian.AppendUint64(msg, p.Epoch)
	msg = binary.BigEndian.AppendUint64(msg, uint64(p.IssuedAt))
	field([]byte(p.Algorithm))
	count(len(p.Nodes))
	for _, n := range p.Nodes {
		field([]byte(n))
	}
	keys := make([]string, 0, len(p.Selector))
	for k := range p.Selector {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	count(len(keys))
	for _, k := range keys {
		field([]byte(k))
		field([]byte(p.Selector[k]))
	}
	count(len(p.Spread))
	for _, k := range p.Spread {
		field([]byte(k))
	}
	if p.RequireAttestation {
		msg = append(msg, 1)
	} else {
		msg = append(msg, 0)
	}
	field(p.SignerSPKI)
	field(p.SignerCertificate)
	return msg
}

// Sign records signer's public key, and its algorithm when p names none, in p
// and signs it. A device-held key signs through the same crypto.Signer seam
// the barrier init statement uses.
func Sign(signer crypto.Signer, p Policy) (Policy, error) {
	if signer == nil {
		return Policy{}, &mtls.UnsupportedSignerError{}
	}
	p, err := ForSigner(p, signer.Public())
	if err != nil {
		return Policy{}, err
	}
	sig, err := mtls.SignNonce(signer, p.Message())
	if err != nil {
		return Policy{}, err
	}
	p.Signature = sig
	if err := p.wellFormed(true); err != nil {
		return Policy{}, err
	}
	return p, nil
}

// ForSigner returns p naming pub as its signing key, unsigned, with pub's
// algorithm when p names none: Message is then exactly the bytes pub's holder
// signs, for a signature made away from this process that Attach completes. A
// key that does not encode as a SubjectPublicKeyInfo or signs with no known
// algorithm is refused with barrierinit.ReasonMalformedKey, an algorithm the
// key does not sign with with ReasonAlgorithmMismatch, and an ill-formed
// policy with barrierinit.ReasonMalformed, each as *PolicyError.
func ForSigner(p Policy, pub crypto.PublicKey) (Policy, error) {
	spki, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return Policy{}, p.refuse(barrierinit.ReasonMalformedKey, err)
	}
	alg, ok := AlgorithmFor(pub)
	if !ok {
		return Policy{}, p.refuse(barrierinit.ReasonMalformedKey, nil)
	}
	if p.Algorithm == "" {
		p.Algorithm = alg
	}
	if p.Algorithm != alg {
		return Policy{}, p.refuse(ReasonAlgorithmMismatch, nil)
	}
	p.SignerSPKI, p.Signature = spki, nil
	if err := p.wellFormed(false); err != nil {
		return Policy{}, err
	}
	return p, nil
}

// Attach returns p carrying signature, a detached signature over p.Message by
// the key p names, once it verifies under that key with p's algorithm. A
// signature that does not verify is refused with
// barrierinit.ReasonBadSignature. Attach proves only that the named key
// signed; whether that key may sign for the tenant is Verify's question.
func Attach(p Policy, signature []byte) (Policy, error) {
	pub, err := p.signerKey()
	if err != nil {
		return Policy{}, err
	}
	if !mtls.VerifyNonceSignature(pub, p.Message(), signature) {
		return Policy{}, p.refuse(barrierinit.ReasonBadSignature, nil)
	}
	p.Signature = bytes.Clone(signature)
	if err := p.wellFormed(true); err != nil {
		return Policy{}, err
	}
	return p, nil
}

// Verify reports whether p is well formed, names an algorithm in
// t.Algorithms that its key signs with, and is signed by the tenant through
// its barrier's signer chain (barrierinit.CheckSigner): at epoch 1 the
// pending first admin, later a key certified by the tenant's CA, and the
// platform only when t.Platform is set because the tenant chose platform
// custody. The algorithm is checked before the signature. Every refusal is a
// *PolicyError.
func Verify(p Policy, t Trust) error {
	if err := p.wellFormed(true); err != nil {
		return err
	}
	if !slices.Contains(t.Algorithms, p.Algorithm) {
		return p.refuse(ReasonAlgorithmRefused, nil)
	}
	if _, err := p.signerKey(); err != nil {
		return err
	}
	err := barrierinit.CheckSigner(barrierinit.Signed{
		Epoch:       p.Epoch,
		IssuedAt:    p.IssuedAt,
		SPKI:        p.SignerSPKI,
		Certificate: p.SignerCertificate,
		Message:     p.Message(),
		Signature:   p.Signature,
	}, t.Anchors)
	var refused *barrierinit.SignerError
	if errors.As(err, &refused) {
		return p.refuse(refused.Reason, refused.Err)
	}
	return err
}

// verifyNew is the check a policy that verified (Verify) must also pass
// before Book.Claim or Book.Advance writes it as a new record: a certified
// policy's signer certificate must be valid, and chain to t's anchors, at the
// trusted acceptance time -- t.At, or now when it is zero -- to the
// nanosecond, so a certificate is refused from the first instant after its
// NotAfter. IssuedAt is the signer's own claim, so it cannot prove a
// certificate that has since expired was valid when the signature was made.
// A record already accepted keeps verifying at its issue time (Verify): the
// chain is judged once, on write, and a retry of the stored policy is
// acknowledged without it (storedMatch).
func verifyNew(p Policy, t Trust) error {
	if len(p.SignerCertificate) == 0 {
		// A first admin's epoch 1 carries no certificate to expire.
		return nil
	}
	at := t.At
	if at.IsZero() {
		at = time.Now()
	}
	// The signature verified at the issue time; judging the same signer at
	// the acceptance instant checks the certificate's validity and chain then.
	err := barrierinit.CheckSigner(barrierinit.Signed{
		Epoch:       p.Epoch,
		IssuedAt:    p.IssuedAt,
		At:          at,
		SPKI:        p.SignerSPKI,
		Certificate: p.SignerCertificate,
		Message:     p.Message(),
		Signature:   p.Signature,
	}, t.Anchors)
	var refused *barrierinit.SignerError
	if errors.As(err, &refused) {
		return p.refuse(ReasonCertificateNotValidNow, err)
	}
	return err
}

// signerKey parses p's signing key and checks that it signs with p's
// algorithm.
func (p Policy) signerKey() (crypto.PublicKey, error) {
	pub, err := x509.ParsePKIXPublicKey(p.SignerSPKI)
	if err != nil {
		return nil, p.refuse(barrierinit.ReasonMalformedKey, err)
	}
	alg, ok := AlgorithmFor(pub)
	if !ok {
		return nil, p.refuse(barrierinit.ReasonMalformedKey, nil)
	}
	if alg != p.Algorithm {
		return nil, p.refuse(ReasonAlgorithmMismatch, nil)
	}
	return pub, nil
}

// wellFormed checks every field's presence, size and shape; signed also
// requires a signature and an encoding within MaxEncodedLength.
func (p Policy) wellFormed(signed bool) error {
	switch {
	case !validName(p.Tenant), strings.Contains(p.Tenant, "/"),
		p.Epoch == 0,
		p.IssuedAt <= 0,
		p.Algorithm == "", !utf8.ValidString(string(p.Algorithm)),
		len(p.SignerSPKI) == 0,
		signed && len(p.Signature) == 0,
		// Exactly one of a named set and a selector.
		(len(p.Nodes) == 0) == (len(p.Selector) == 0),
		// Spread keys spread a selector's nodes; a named set is placed as named.
		len(p.Spread) > 0 && len(p.Selector) == 0,
		len(p.Nodes) > MaxEntries, len(p.Selector) > MaxEntries, len(p.Spread) > MaxEntries,
		!distinctNames(p.Nodes), !distinctNames(p.Spread):
		return p.refuse(barrierinit.ReasonMalformed, nil)
	}
	for k, v := range p.Selector {
		if !validName(k) || len(v) > MaxFieldLength || !utf8.ValidString(v) {
			return p.refuse(barrierinit.ReasonMalformed, nil)
		}
	}
	for _, n := range []int{len(p.Algorithm), len(p.SignerSPKI), len(p.SignerCertificate), len(p.Signature)} {
		if n > MaxFieldLength {
			return p.refuse(barrierinit.ReasonMalformed, nil)
		}
	}
	// Fields each within their bounds can still add up to a record Parse
	// refuses; a signed policy must encode within MaxEncodedLength.
	if signed {
		if _, err := p.Marshal(); err != nil {
			return err
		}
	}
	return nil
}

// validName reports whether s is a non-empty name within MaxFieldLength in
// valid UTF-8: the record is stored as JSON, which would replace an invalid
// byte and so change the signed bytes after the signature verified.
func validName(s string) bool { return s != "" && len(s) <= MaxFieldLength && utf8.ValidString(s) }

// distinctNames reports whether every name is valid and none repeats.
func distinctNames(names []string) bool {
	seen := make(map[string]struct{}, len(names))
	for _, n := range names {
		if !validName(n) {
			return false
		}
		if _, dup := seen[n]; dup {
			return false
		}
		seen[n] = struct{}{}
	}
	return true
}

// Marshal encodes p as a client sends it and the Book stores it. An encoding
// over MaxEncodedLength, which Parse would refuse, is refused with
// barrierinit.ReasonMalformed as *PolicyError.
func (p Policy) Marshal() ([]byte, error) {
	raw, err := json.Marshal(p)
	if err != nil {
		return nil, p.refuse(barrierinit.ReasonMalformed, err)
	}
	if len(raw) > MaxEncodedLength {
		return nil, p.refuse(barrierinit.ReasonMalformed, nil)
	}
	return raw, nil
}

// Parse decodes a policy a client sent. An oversized or undecodable one is
// refused with *PolicyError; Parse does not verify the signature.
func Parse(raw []byte) (Policy, error) {
	if len(raw) == 0 || len(raw) > MaxEncodedLength {
		return Policy{}, &PolicyError{Reason: barrierinit.ReasonMalformed}
	}
	var p Policy
	if err := json.Unmarshal(raw, &p); err != nil {
		return Policy{}, &PolicyError{Reason: barrierinit.ReasonMalformed, Err: err}
	}
	return p, nil
}

func (p Policy) refuse(reason barrierinit.Reason, err error) *PolicyError {
	return &PolicyError{Tenant: p.Tenant, Epoch: p.Epoch, Reason: reason, Err: err}
}
