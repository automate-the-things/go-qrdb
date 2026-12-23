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

package seed

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// DocumentVersion is the only seed document version this node reads.
const DocumentVersion = 1

// Document is the signed payload of a seed.
type Document struct {
	// Version is DocumentVersion.
	Version int `json:"version"`
	// SignatureScheme identifies the scheme the envelope's signatures use,
	// per the cryptographic agility contract (go-xkms
	// docs/crypto-agility/engineering.md). It sits inside the payload, so
	// it is covered by the signature it names; Open refuses a scheme
	// outside the node's Policy.
	SignatureScheme string `json:"signature_scheme"`
	// Tenants are the tenants first boot creates.
	Tenants []Tenant `json:"tenants"`
}

// Tenant is one seeded tenant.
type Tenant struct {
	ID          string       `json:"id"`
	DisplayName string       `json:"display_name,omitempty"`
	FirstAdmin  FirstAdmin   `json:"first_admin"`
	Roles       []Role       `json:"roles,omitempty"`
	Assignments []Assignment `json:"assignments,omitempty"`
	Databases   []Database   `json:"databases,omitempty"`
}

// FirstAdmin is the tenant's first Admin (tenant-first-admin), bound by
// exactly one of a presented certificate or a CSR. A seed never carries the
// admin's private key.
type FirstAdmin struct {
	Username string `json:"username"`
	CertPEM  string `json:"cert_pem,omitempty"`
	CSRPEM   string `json:"csr_pem,omitempty"`
	// ChainPEM holds intermediates for CertPEM. Optional.
	ChainPEM string `json:"chain_pem,omitempty"`
	// TrustAnchorsPEM registers the tenant's trust anchors, which a
	// presented CertPEM must chain to. Required with CertPEM, optional with
	// a CSR (whose certificate the tenant's own CA issues).
	TrustAnchorsPEM string `json:"trust_anchors_pem,omitempty"`
}

// Role is one custom role in a seeded tenant.
type Role struct {
	Name        string   `json:"name"`
	Permissions []string `json:"permissions"`
}

// Assignment grants a role to the tenant's first Admin. Role names a role of
// the seed's tenant or a built-in role.
type Assignment struct {
	Username string `json:"username"`
	Role     string `json:"role"`
}

// Database is one database in a seeded tenant.
type Database struct {
	Name string `json:"name"`
}

// Verifier is the seed verification seam (`seed-signing`), filled by
// go-xkms. VerifySeed returns nil only when sigs carry a valid signature,
// under scheme, over pae by a key the deployment trusts to sign seeds.
type Verifier interface {
	VerifySeed(ctx context.Context, scheme string, pae []byte, sigs []Signature) error
}

// VerifierFunc adapts a function to Verifier.
type VerifierFunc func(ctx context.Context, scheme string, pae []byte, sigs []Signature) error

// VerifySeed calls f.
func (f VerifierFunc) VerifySeed(ctx context.Context, scheme string, pae []byte, sigs []Signature) error {
	return f(ctx, scheme, pae, sigs)
}

// Policy is the node's seed policy: the signature schemes it accepts. An
// empty policy accepts none.
type Policy struct {
	Schemes []string
}

// Allows reports whether scheme is in the policy.
func (p Policy) Allows(scheme string) bool {
	return scheme != "" && slices.Contains(p.Schemes, scheme)
}

// Seed is a verified seed: only Open returns one.
type Seed struct {
	// Document is the verified payload.
	Document Document
	// Digest is the hex SHA-256 of the signed payload: the seed's identity.
	// Two seeds are the same seed exactly when their digests are equal.
	Digest string

	verified bool
}

// Open decodes the DSSE envelope raw, refuses a scheme outside policy,
// verifies the signature through v, and checks the document. It writes
// nothing. A nil v is refused with *NoVerifierError.
func Open(ctx context.Context, raw []byte, v Verifier, policy Policy) (*Seed, error) {
	if v == nil {
		return nil, &NoVerifierError{}
	}
	env, payload, err := parseEnvelope(raw)
	if err != nil {
		return nil, err
	}
	// The scheme is read before verification only to pick it; it is
	// trusted only once the signature over the payload that names it holds.
	var head struct {
		SignatureScheme string `json:"signature_scheme"`
	}
	if err := json.Unmarshal(payload, &head); err != nil {
		return nil, &MalformedSeedError{Reason: "payload: " + err.Error()}
	}
	if !policy.Allows(head.SignatureScheme) {
		return nil, &SchemeRefusedError{Scheme: head.SignatureScheme}
	}
	if err := v.VerifySeed(ctx, head.SignatureScheme, PAE(env.PayloadType, payload), env.Signatures); err != nil {
		return nil, &VerificationError{Scheme: head.SignatureScheme, Cause: err}
	}
	if bytes.Contains(payload, []byte("PRIVATE KEY")) {
		return nil, &PrivateKeyError{Where: "payload"}
	}
	var doc Document
	if err := strictUnmarshal(payload, &doc); err != nil {
		return nil, &MalformedSeedError{Reason: "payload: " + err.Error()}
	}
	// The byte search above misses a key whose text a JSON escape hides
	// (\u0050RIVATE); the decoded strings show it.
	if where := privateKeyIn(&doc); where != "" {
		return nil, &PrivateKeyError{Where: where}
	}
	if err := validate(&doc); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	return &Seed{Document: doc, Digest: hex.EncodeToString(sum[:]), verified: true}, nil
}

func strictUnmarshal(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	// More misses a stray closing } or ]; a second Decode meets anything
	// after the value.
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("trailing data after the JSON value")
	}
	return nil
}

// privateKeyIn names the first decoded string of doc that holds private key
// text, or returns "".
func privateKeyIn(doc *Document) string {
	has := func(s string) bool { return strings.Contains(s, "PRIVATE KEY") }
	if has(doc.SignatureScheme) {
		return "signature_scheme"
	}
	for _, t := range doc.Tenants {
		where := "tenant " + strconv.Quote(t.ID)
		fields := map[string]string{
			"id": t.ID, "display_name": t.DisplayName,
			"first_admin.username": t.FirstAdmin.Username, "first_admin.cert_pem": t.FirstAdmin.CertPEM,
			"first_admin.csr_pem": t.FirstAdmin.CSRPEM, "first_admin.chain_pem": t.FirstAdmin.ChainPEM,
			"first_admin.trust_anchors_pem": t.FirstAdmin.TrustAnchorsPEM,
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if has(fields[name]) {
				return where + ": " + name
			}
		}
		for _, r := range t.Roles {
			if has(r.Name) || slices.ContainsFunc(r.Permissions, has) {
				return where + ": role"
			}
		}
		for _, a := range t.Assignments {
			if has(a.Username) || has(a.Role) {
				return where + ": assignment"
			}
		}
		for _, d := range t.Databases {
			if has(d.Name) {
				return where + ": database"
			}
		}
	}
	return ""
}

// validate checks every item of doc, so Apply never meets an item it must
// refuse after an earlier one is written.
func validate(doc *Document) error {
	if doc.Version != DocumentVersion {
		return &InvalidSeedError{Reason: fmt.Sprintf("version %d, want %d", doc.Version, DocumentVersion)}
	}
	if len(doc.Tenants) == 0 {
		return &InvalidSeedError{Reason: "no tenants"}
	}
	builtIn := map[string]bool{}
	for _, r := range role.BuiltInRoles("") {
		builtIn[r.Name] = true
	}
	tenants := map[string]bool{}
	for i := range doc.Tenants {
		t := &doc.Tenants[i]
		where := fmt.Sprintf("tenant %q", t.ID)
		if err := tenant.ValidateTenantID(t.ID); err != nil {
			return &InvalidSeedError{Reason: where + ": " + err.Error()}
		}
		if tenants[t.ID] {
			return &InvalidSeedError{Reason: where + ": listed twice"}
		}
		tenants[t.ID] = true
		if err := validateFirstAdmin(&t.FirstAdmin); err != nil {
			return &InvalidSeedError{Reason: where + ": first admin: " + err.Error()}
		}
		roles := map[string]bool{}
		for _, r := range t.Roles {
			switch {
			case strings.TrimSpace(r.Name) == "":
				return &InvalidSeedError{Reason: where + ": role with no name"}
			case builtIn[r.Name]:
				return &InvalidSeedError{Reason: where + ": role " + r.Name + " is built in"}
			case roles[r.Name]:
				return &InvalidSeedError{Reason: where + ": role " + r.Name + " listed twice"}
			case len(r.Permissions) == 0:
				return &InvalidSeedError{Reason: where + ": role " + r.Name + " grants nothing"}
			}
			roles[r.Name] = true
		}
		seen := map[Assignment]bool{}
		for _, a := range t.Assignments {
			switch {
			case a.Username != t.FirstAdmin.Username:
				return &InvalidSeedError{Reason: where + ": assignment names " + a.Username + ", not the tenant's first admin"}
			case !roles[a.Role] && !builtIn[a.Role]:
				return &InvalidSeedError{Reason: where + ": assignment names unknown role " + a.Role}
			case seen[a]:
				return &InvalidSeedError{Reason: where + ": assignment of " + a.Role + " listed twice"}
			}
			seen[a] = true
		}
		dbs := map[string]bool{}
		for _, d := range t.Databases {
			switch {
			case strings.TrimSpace(d.Name) == "":
				return &InvalidSeedError{Reason: where + ": database with no name"}
			case dbs[d.Name]:
				return &InvalidSeedError{Reason: where + ": database " + d.Name + " listed twice"}
			}
			dbs[d.Name] = true
		}
	}
	return nil
}

func validateFirstAdmin(a *FirstAdmin) error {
	if strings.TrimSpace(a.Username) == "" {
		return fmt.Errorf("no username")
	}
	switch {
	case a.CertPEM != "" && a.CSRPEM != "":
		return fmt.Errorf("both a certificate and a CSR; give one")
	case a.CertPEM != "":
		der, err := onePEM(a.CertPEM, "CERTIFICATE")
		if err != nil {
			return err
		}
		if _, err := x509.ParseCertificate(der); err != nil {
			return fmt.Errorf("certificate: %w", err)
		}
		if a.TrustAnchorsPEM == "" {
			return fmt.Errorf("a presented certificate needs the tenant's trust anchors")
		}
	case a.CSRPEM != "" && a.ChainPEM != "":
		return fmt.Errorf("a chain belongs to a presented certificate, not a CSR")
	case a.CSRPEM != "":
		der, err := onePEM(a.CSRPEM, "CERTIFICATE REQUEST")
		if err != nil {
			return err
		}
		csr, err := x509.ParseCertificateRequest(der)
		if err != nil {
			return fmt.Errorf("CSR: %w", err)
		}
		if err := csr.CheckSignature(); err != nil {
			return fmt.Errorf("CSR signature: %w", err)
		}
	default:
		return fmt.Errorf("neither a certificate nor a CSR")
	}
	for name, s := range map[string]string{"chain": a.ChainPEM, "trust anchors": a.TrustAnchorsPEM} {
		if err := certificates(s); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// certificates accepts an empty s or one of CERTIFICATE blocks only, each of
// which parses.
func certificates(s string) error {
	rest := []byte(s)
	for len(bytes.TrimSpace(rest)) != 0 {
		var block *pem.Block
		var err error
		block, rest, err = nextPEM(rest)
		if err != nil {
			return err
		}
		if block.Type != "CERTIFICATE" {
			return fmt.Errorf("PEM block %q, want CERTIFICATE", block.Type)
		}
		if _, err := x509.ParseCertificate(block.Bytes); err != nil {
			return err
		}
	}
	return nil
}

func onePEM(s, want string) ([]byte, error) {
	block, rest, err := nextPEM([]byte(s))
	if err != nil {
		return nil, err
	}
	if block.Type != want {
		return nil, fmt.Errorf("PEM block %q, want %q", block.Type, want)
	}
	if len(bytes.TrimSpace(rest)) != 0 {
		return nil, fmt.Errorf("more than one PEM block")
	}
	return block.Bytes, nil
}

// nextPEM decodes the PEM block data starts with. pem.Decode skips any text
// before a block, so raw key material placed ahead of a certificate would
// pass unseen; nextPEM refuses anything but whitespace before the block.
func nextPEM(data []byte) (*pem.Block, []byte, error) {
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	block, rest := pem.Decode(trimmed)
	if block == nil {
		return nil, nil, fmt.Errorf("no PEM block")
	}
	if !bytes.HasPrefix(trimmed, []byte("-----BEGIN "+block.Type+"-----")) {
		return nil, nil, fmt.Errorf("text before the PEM block")
	}
	return block, rest, nil
}
