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

package auth

import "time"

// AuthFactorType identifies the kind of authentication factor a user has
// registered. Four first-class types are supported per
// docs/auth-factors/architecture.md.
type AuthFactorType string

const (
	// AuthFactorMTLS designates a client certificate / mTLS factor. The
	// credential lookup key is the SHA-256 fingerprint of the certificate.
	AuthFactorMTLS AuthFactorType = "mtls"

	// AuthFactorFIDO2 designates a WebAuthn / FIDO2 authenticator. The
	// credential lookup key is the WebAuthn credentialID bytes.
	AuthFactorFIDO2 AuthFactorType = "fido2"

	// AuthFactorPIV designates a PIV smart card (NIST SP 800-73-4). The
	// credential lookup key is the SHA-256 fingerprint of the slot certificate.
	AuthFactorPIV AuthFactorType = "piv"

	// AuthFactorPKCS11 designates a PKCS#11 / HSM hardware key. The credential
	// lookup key is SHA-256(SubjectPublicKeyInfo DER) of the enrolled public key
	// (32 bytes). The matching public key is stored in
	// Metadata["public_key_pem"] or Metadata["public_key_der"]; possession is
	// proven by an ECDSA/RSA/Ed25519 signature over a server nonce.
	AuthFactorPKCS11 AuthFactorType = "pkcs11"
)

// IsValid reports whether the receiver is one of the supported factor types.
func (t AuthFactorType) IsValid() bool {
	switch t {
	case AuthFactorMTLS, AuthFactorFIDO2, AuthFactorPIV, AuthFactorPKCS11:
		return true
	default:
		return false
	}
}

// String returns the canonical string form of the factor type.
func (t AuthFactorType) String() string {
	return string(t)
}

// Provenance identifies who created a factor record. It is a free-form
// string by spec; the canonical values are listed below.
const (
	// FactorCreatedBySelf indicates the user enrolled the factor themselves.
	FactorCreatedBySelf = "self"

	// FactorCreatedByAdmin indicates an administrator (SO PIN holder) enrolled
	// the factor on behalf of the user.
	FactorCreatedByAdmin = "admin"

	// FactorCreatedByCeremony indicates the factor was bound during a
	// custodian / unseal ceremony.
	FactorCreatedByCeremony = "ceremony"
)

// AuthFactor is a single authentication credential bound to a user. A user
// may have many AuthFactor records and authenticate with any one of them.
//
// The Credential blob carries the canonical lookup key for the factor type —
// the same bytes that an inbound auth event reduces to:
//
//	mtls  : SHA-256(cert)                       (32 bytes)
//	fido2 : WebAuthn credentialID               (variable length)
//	piv   : SHA-256(slot cert)                  (32 bytes)
//	pkcs11: SHA-256(SubjectPublicKeyInfo DER)    (32 bytes)
//
// Rich associated data (cert PEM, COSE public key, sign counter, AAGUID,
// slot ID, card serial number) belongs in Metadata, not in Credential.
// Keeping Credential narrow lets the lookup index be type-agnostic and
// vendor-agnostic.
//
// Hardware-specific verification (WebAuthn signature, PIV chain validation,
// mTLS chain validation, PKCS#11 public-key possession proof) is the
// responsibility of the transport layers in go-xkms; this layer only provides
// the User <-> Factor mapping.
type AuthFactor struct {
	// ID is the stable factor identifier (UUID). Stable across rotations is
	// not guaranteed — Rotate produces a new ID.
	ID string `json:"id"`

	// UserID is the owning user's numeric identifier.
	UserID uint64 `json:"user_id"`

	// Type is one of the AuthFactor* constants.
	Type AuthFactorType `json:"type"`

	// Label is a user-supplied display name (e.g., "YubiKey 5C - work").
	Label string `json:"label,omitempty"`

	// Credential is the type-specific opaque credential blob.
	Credential []byte `json:"credential"`

	// SPKICredential is an optional secondary lookup credential derived from
	// the subject public key rather than the full certificate. For mtls and
	// piv factors it carries SHA-256(cert.RawSubjectPublicKeyInfo) (32 bytes)
	// — the same digest as user.ComputeSPKIThumbprint, in raw-byte form.
	//
	// Because the SPKI digest covers only the public key, it survives
	// certificate renewal with the same keypair: a renewed cert produces a
	// new SHA-256(cert) Credential but an identical SPKICredential, so login
	// keeps working without re-enrollment. Empty for fido2 factors and for
	// records enrolled before SPKI indexing was introduced.
	SPKICredential []byte `json:"spki_credential,omitempty"`

	// Metadata holds vendor / AAGUID / cert serial / slot info. Never carries
	// private key material.
	Metadata map[string]string `json:"metadata,omitempty"`

	// RegisteredAt is the UTC time the factor was first added.
	RegisteredAt time.Time `json:"registered_at"`

	// LastUsedAt is the UTC time of the most recent successful login with
	// this factor. Nil before the first successful authentication.
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`

	// RevokedAt is the UTC time the factor was soft-deleted. Nil while the
	// factor is active. A non-nil RevokedAt makes the factor unusable for
	// authentication.
	RevokedAt *time.Time `json:"revoked_at,omitempty"`

	// ExpiresAt is the time from which the factor no longer exists for a
	// sign-in: the NotAfter of the certificate binding it was written for. Nil
	// for a factor that does not expire. It is server-owned: only a binding
	// write sets it, and an add or a rotation that carries one is refused.
	ExpiresAt *time.Time `json:"expires_at,omitempty"`

	// CreatedBy is the provenance string ("self", "admin", "ceremony").
	CreatedBy string `json:"created_by,omitempty"`
}

// IsActive reports whether the factor is currently usable for login.
func (f *AuthFactor) IsActive() bool {
	return f != nil && f.RevokedAt == nil
}

// IsExpired reports whether the factor carries an ExpiresAt that is at or
// before now. A factor without one never expires. Expiry is separate from
// IsActive: it is a property of the record at a given time, never written.
func (f *AuthFactor) IsExpired(now time.Time) bool {
	return f != nil && f.ExpiresAt != nil && !now.Before(*f.ExpiresAt)
}

// Clone returns a deep copy of the factor. Useful when callers need to
// mutate a record without disturbing the canonical store representation.
func (f *AuthFactor) Clone() *AuthFactor {
	if f == nil {
		return nil
	}
	out := *f
	if f.Credential != nil {
		out.Credential = append([]byte(nil), f.Credential...)
	}
	if f.SPKICredential != nil {
		out.SPKICredential = append([]byte(nil), f.SPKICredential...)
	}
	if f.Metadata != nil {
		out.Metadata = make(map[string]string, len(f.Metadata))
		for k, v := range f.Metadata {
			out.Metadata[k] = v
		}
	}
	if f.LastUsedAt != nil {
		t := *f.LastUsedAt
		out.LastUsedAt = &t
	}
	if f.RevokedAt != nil {
		t := *f.RevokedAt
		out.RevokedAt = &t
	}
	if f.ExpiresAt != nil {
		t := *f.ExpiresAt
		out.ExpiresAt = &t
	}
	return &out
}

// Principal is a transport-agnostic projection of a user used by login
// resolution. It carries only the fields needed to mint a session.
//
// pkg/auth deliberately does not import pkg/user (and vice versa) — callers
// adapt their concrete user types into a Principal via UserLookup.
type Principal struct {
	// ID is the numeric user identifier matching AuthFactor.UserID.
	ID uint64 `json:"id"`

	// Username is the human-readable login name.
	Username string `json:"username"`

	// Email is the contact email when present.
	Email string `json:"email,omitempty"`

	// TenantID identifies the tenant scope of this principal.
	TenantID string `json:"tenant_id,omitempty"`

	// Roles is the list of role names assigned to this principal.
	Roles []string `json:"roles,omitempty"`

	// Active reports whether the user account's lifecycle state permits a
	// login. A login ceremony refuses a principal that is not Active before
	// it verifies any proof or issues any session.
	Active bool `json:"active"`

	// Lifecycle is the account's lifecycle state (pending, active,
	// suspended, locked, disabled, deleting) when the resolver knows it. It
	// names the state in the refusal of an inactive principal; Active, not
	// Lifecycle, decides whether a login may proceed.
	Lifecycle string `json:"lifecycle,omitempty"`
}
