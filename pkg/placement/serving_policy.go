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

package placement

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/binary"
	"slices"
	"sort"
)

// ServingPolicyKind names how a serving policy chooses its nodes.
type ServingPolicyKind string

const (
	// ServingPolicyNodeSet admits exactly the nodes the policy names.
	ServingPolicyNodeSet ServingPolicyKind = "node-set"

	// ServingPolicySelector admits every node whose attested attributes
	// match each of the policy's AttributeMatch terms.
	ServingPolicySelector ServingPolicyKind = "selector"
)

// Node attribute keys a NodeAttributeSource supplies. The attested class and
// level come from a verifier's appraisal; operator, site and jurisdiction
// from the node's enrolment record. A source may supply further keys.
const (
	NodeAttributeClass        = "class"
	NodeAttributeLevel        = "level"
	NodeAttributeOperator     = "operator"
	NodeAttributeSite         = "site"
	NodeAttributeJurisdiction = "jurisdiction"
)

// Signature schemes a serving policy may name. The scheme is an identified
// parameter carried in the policy record, inside what is signed (the
// cryptographic agility contract, go-xkms docs/crypto-agility/engineering.md):
// a verifier never infers it from the key, and a policy whose scheme is
// outside the cluster's allowed list is refused before its signature is
// checked.
const (
	ServingPolicySchemeEd25519         = "ed25519"
	ServingPolicySchemeECDSAP256SHA256 = "ecdsa-p256-sha256"
	ServingPolicySchemeECDSAP384SHA384 = "ecdsa-p384-sha384"
)

// servingPolicyContext separates a serving policy's signed message from every
// other message the same key may sign.
const servingPolicyContext = "go-qrdb/serving-policy/v1"

// AttributeMatch is one selector term: the node's attribute Key must hold one
// of Values.
type AttributeMatch struct {
	Key    string
	Values []string
}

// ServingPolicy is a tenant's signed placement policy: the nodes its Raft
// groups, its home group included, may have replicas on. Kind chooses a named
// node set (Nodes) or a selector over attested node attributes (Selector).
// SpreadKeys spread a group's replicas evenly over the values of each named
// attribute. RequireAttestation admits only nodes the attribute source
// reports as attested; for such a tenant an owner-sealed blob is never
// shipped. Scheme, SignerSPKI and every other field but Signature are signed.
type ServingPolicy struct {
	TenantID           string
	Version            uint64
	Kind               ServingPolicyKind
	Nodes              []string
	Selector           []AttributeMatch
	SpreadKeys         []string
	RequireAttestation bool

	// Scheme identifies the signature algorithm (ServingPolicyScheme*).
	Scheme string
	// SignerSPKI is the signer's public key, PKIX DER.
	SignerSPKI []byte
	// Signature is over Message().
	Signature []byte
}

// Validate reports the first malformed field as a *ServingPolicyInvalidError.
// It does not check the signature.
func (p *ServingPolicy) Validate() error {
	invalid := func(field, reason string) error {
		tenant := ""
		if p != nil {
			tenant = p.TenantID
		}
		return &ServingPolicyInvalidError{TenantID: tenant, Field: field, Reason: reason}
	}
	switch {
	case p == nil:
		return invalid("policy", "is missing")
	case p.TenantID == "":
		return invalid("TenantID", "is empty")
	case p.Scheme == "":
		return invalid("Scheme", "is empty")
	}
	switch p.Kind {
	case ServingPolicyNodeSet:
		if len(p.Nodes) == 0 {
			return invalid("Nodes", "a node-set policy names no node")
		}
		if len(p.Selector) > 0 {
			return invalid("Selector", "a node-set policy carries a selector")
		}
		if reason := distinctNonEmpty(p.Nodes); reason != "" {
			return invalid("Nodes", reason)
		}
	case ServingPolicySelector:
		if len(p.Selector) == 0 {
			return invalid("Selector", "a selector policy has no term")
		}
		if len(p.Nodes) > 0 {
			return invalid("Nodes", "a selector policy names nodes")
		}
		keys := make([]string, 0, len(p.Selector))
		for _, m := range p.Selector {
			if len(m.Values) == 0 {
				return invalid("Selector", "term "+m.Key+" admits no value")
			}
			if reason := distinctNonEmpty(m.Values); reason != "" {
				return invalid("Selector", "term "+m.Key+": "+reason)
			}
			keys = append(keys, m.Key)
		}
		if reason := distinctNonEmpty(keys); reason != "" {
			return invalid("Selector", reason)
		}
	default:
		return invalid("Kind", "is not node-set or selector")
	}
	if reason := distinctNonEmpty(p.SpreadKeys); reason != "" {
		return invalid("SpreadKeys", reason)
	}
	return nil
}

func distinctNonEmpty(values []string) string {
	seen := make(map[string]struct{}, len(values))
	for _, v := range values {
		if v == "" {
			return "holds an empty entry"
		}
		if _, dup := seen[v]; dup {
			return "holds " + v + " twice"
		}
		seen[v] = struct{}{}
	}
	return ""
}

// Message is the canonical byte string the policy's signature covers: every
// field but Signature, the scheme and the signer key included, each
// length-prefixed, sets sorted so that the order a caller lists them in does
// not change the message.
func (p *ServingPolicy) Message() []byte {
	var b bytes.Buffer
	putString := func(s string) {
		b.Write(binary.AppendUvarint(nil, uint64(len(s))))
		b.WriteString(s)
	}
	putSet := func(values []string) {
		sorted := slices.Clone(values)
		sort.Strings(sorted)
		b.Write(binary.AppendUvarint(nil, uint64(len(sorted))))
		for _, v := range sorted {
			putString(v)
		}
	}
	putString(servingPolicyContext)
	putString(p.TenantID)
	b.Write(binary.BigEndian.AppendUint64(nil, p.Version))
	putString(string(p.Kind))
	putString(p.Scheme)
	putString(string(p.SignerSPKI))
	if p.RequireAttestation {
		b.WriteByte(1)
	} else {
		b.WriteByte(0)
	}
	putSet(p.Nodes)
	terms := slices.Clone(p.Selector)
	sort.Slice(terms, func(i, j int) bool { return terms[i].Key < terms[j].Key })
	b.Write(binary.AppendUvarint(nil, uint64(len(terms))))
	for _, m := range terms {
		putString(m.Key)
		putSet(m.Values)
	}
	putSet(p.SpreadKeys)
	return b.Bytes()
}

// SignServingPolicy sets p's Scheme, SignerSPKI and Signature with signer
// under scheme. The signer's key must be of the scheme's algorithm.
func SignServingPolicy(signer crypto.Signer, scheme string, p ServingPolicy) (ServingPolicy, error) {
	if signer == nil {
		return ServingPolicy{}, &ServingPolicySignatureError{TenantID: p.TenantID, Reason: "no signer"}
	}
	if err := schemeMatchesKey(scheme, signer.Public()); err != nil {
		return ServingPolicy{}, &ServingPolicySignatureError{TenantID: p.TenantID, Reason: err.Error()}
	}
	spki, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil {
		return ServingPolicy{}, &ServingPolicySignatureError{TenantID: p.TenantID, Reason: "signer key", Err: err}
	}
	p.Scheme = scheme
	p.SignerSPKI = spki
	p.Signature = nil
	if err := p.Validate(); err != nil {
		return ServingPolicy{}, err
	}
	msg := p.Message()
	var sig []byte
	switch scheme {
	case ServingPolicySchemeEd25519:
		sig, err = signer.Sign(rand.Reader, msg, crypto.Hash(0))
	case ServingPolicySchemeECDSAP256SHA256:
		digest := sha256.Sum256(msg)
		sig, err = signer.Sign(rand.Reader, digest[:], crypto.SHA256)
	case ServingPolicySchemeECDSAP384SHA384:
		digest := sha512.Sum384(msg)
		sig, err = signer.Sign(rand.Reader, digest[:], crypto.SHA384)
	}
	if err != nil {
		return ServingPolicy{}, &ServingPolicySignatureError{TenantID: p.TenantID, Reason: "sign", Err: err}
	}
	p.Signature = sig
	return p, nil
}

// ServingPolicyAnchors is what a cluster verifies a serving policy against:
// the signature schemes its policy allows and the tenant's trusted signer
// keys (PKIX DER).
type ServingPolicyAnchors struct {
	AllowedSchemes []string
	Signers        [][]byte
}

// VerifyServingPolicy checks p is well formed, names a scheme the cluster
// allows, is signed by one of the anchors' signers under that scheme, and
// carries a valid signature over its Message. A scheme outside the allowed
// list is a *ServingPolicySchemeError; every other signature failure a
// *ServingPolicySignatureError.
func VerifyServingPolicy(p *ServingPolicy, anchors ServingPolicyAnchors) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if !slices.Contains(anchors.AllowedSchemes, p.Scheme) {
		return &ServingPolicySchemeError{TenantID: p.TenantID, Scheme: p.Scheme, Allowed: slices.Clone(anchors.AllowedSchemes)}
	}
	refuse := func(reason string, err error) error {
		return &ServingPolicySignatureError{TenantID: p.TenantID, Reason: reason, Err: err}
	}
	if !slices.ContainsFunc(anchors.Signers, func(s []byte) bool { return bytes.Equal(s, p.SignerSPKI) }) {
		return refuse("signer is not a trusted signer of the tenant", nil)
	}
	pub, err := x509.ParsePKIXPublicKey(p.SignerSPKI)
	if err != nil {
		return refuse("signer key", err)
	}
	if err := schemeMatchesKey(p.Scheme, pub); err != nil {
		return refuse(err.Error(), nil)
	}
	if len(p.Signature) == 0 {
		return refuse("unsigned", nil)
	}
	msg := p.Message()
	ok := false
	switch p.Scheme {
	case ServingPolicySchemeEd25519:
		ok = ed25519.Verify(pub.(ed25519.PublicKey), msg, p.Signature)
	case ServingPolicySchemeECDSAP256SHA256:
		digest := sha256.Sum256(msg)
		ok = ecdsa.VerifyASN1(pub.(*ecdsa.PublicKey), digest[:], p.Signature)
	case ServingPolicySchemeECDSAP384SHA384:
		digest := sha512.Sum384(msg)
		ok = ecdsa.VerifyASN1(pub.(*ecdsa.PublicKey), digest[:], p.Signature)
	}
	if !ok {
		return refuse("bad signature", nil)
	}
	return nil
}

// schemeMatchesKey refuses a key that is not of the scheme's algorithm, and a
// scheme this package does not implement.
func schemeMatchesKey(scheme string, pub crypto.PublicKey) error {
	mismatch := &schemeKeyMismatch{scheme: scheme}
	switch scheme {
	case ServingPolicySchemeEd25519:
		if _, ok := pub.(ed25519.PublicKey); !ok {
			return mismatch
		}
	case ServingPolicySchemeECDSAP256SHA256, ServingPolicySchemeECDSAP384SHA384:
		key, ok := pub.(*ecdsa.PublicKey)
		if !ok {
			return mismatch
		}
		curve := elliptic.P256()
		if scheme == ServingPolicySchemeECDSAP384SHA384 {
			curve = elliptic.P384()
		}
		if key.Curve != curve {
			return mismatch
		}
	default:
		return &schemeKeyMismatch{scheme: scheme, unknown: true}
	}
	return nil
}

type schemeKeyMismatch struct {
	scheme  string
	unknown bool
}

func (e *schemeKeyMismatch) Error() string {
	if e.unknown {
		return "scheme " + e.scheme + " is not implemented"
	}
	return "signer key is not a " + e.scheme + " key"
}
