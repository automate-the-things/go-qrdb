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

package serviceprincipal

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	// keyPrefixCertificate holds, under <tenant>/<issuer>/<name>, the claim of
	// the binding the certificate proves: <principal id>/<credential id>.
	// Without it a binding proves nothing, so a certificate never proves two
	// principals, and it names one binding, so releasing an earlier one leaves
	// it in place.
	keyPrefixCertificate = "__sys:service_principal_idx/certificate/"

	// maxCredentials bounds the credentials of one record.
	maxCredentials = 64

	// secretSize is the length of a client credential's random secret.
	secretSize = 32

	// issuerSize is the length of a SHA-256 digest.
	issuerSize = 32
)

// SecretStore is the credential store client credentials' secrets are held
// in. Each call acts on the store of the tenant bound to ctx.
// service.CredentialServicer satisfies it.
type SecretStore interface {
	CredentialStore(ctx context.Context, name string, value []byte) error
	CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error)
	CredentialDelete(ctx context.Context, name string) error
	CredentialStrategy(ctx context.Context) (string, error)
}

// WithSecretStore sets the store client credentials' secrets are held in.
// Without it a client credential is neither created nor accepted.
func WithSecretStore(secrets SecretStore) Option {
	return func(o *options) { o.secrets = secrets }
}

// WithCredentialGate refuses a new credential with active's error until it
// returns nil: a member that cannot read a record's credentials would drop
// them at its next write. A nil active leaves the store open.
func WithCredentialGate(active func() error) Option {
	return func(o *options) { o.credentialGate = active }
}

func (s *kvStore) BindCertificate(ctx context.Context, req *BindCertificateRequest) (*ServicePrincipal, error) {
	return s.bindCertificate(ctx, req, nil)
}

func (s *kvStore) bindCertificate(ctx context.Context, req *BindCertificateRequest, o *pendingOutcome) (*ServicePrincipal, error) {
	const op = "bind certificate"
	if req == nil {
		return nil, &ValidationError{Field: "request", Reason: "must not be nil"}
	}
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	if err := validateName(req.Name); err != nil {
		return nil, err
	}
	issuer, err := normalizeIssuer(req.Issuer)
	if err != nil {
		return nil, err
	}
	if err := s.credentialsOpen(); err != nil {
		return nil, err
	}
	// The record is read before the claim: a claim for a record that does not
	// exist would keep the certificate from every other one.
	p, _, err := read(ctx, kv, tenantID, req.ID, op)
	if err != nil {
		return nil, err
	}
	key, credentialID := certificateKey(tenantID, issuer, req.Name), uuid.NewString()
	taken := &CertificateBoundError{Name: req.Name, Issuer: issuer}
	// A binding the record holds is not claimed again: an unbind under way has
	// released its claim, and one taken here would outlive the binding.
	if p.certificate(issuer, req.Name) != nil {
		return nil, taken
	}
	claimed, err := kv.PutIfAbsent(ctx, key, certificateClaim(p.ID, credentialID))
	if err != nil {
		s.releaseUnbound(ctx, kv, p, key, credentialID)
		return nil, &StoreError{Op: op, Detail: "claim certificate", Err: err}
	}
	if !claimed {
		// A claim this record already holds without the binding is what an
		// interrupted bind left: this one completes that binding.
		held, err := kv.Get(ctx, key)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "claim lookup", Err: err}
		}
		principalID, left, _ := strings.Cut(string(held), "/")
		if principalID != p.ID || left == "" {
			return nil, taken
		}
		credentialID = left
	}
	bound, err := s.addCredential(ctx, kv, tenantID, p.ID, op, Credential{
		ID:     credentialID,
		Kind:   CredentialCertificate,
		Name:   req.Name,
		Issuer: issuer,
	}, o)
	if err != nil {
		s.releaseUnbound(ctx, kv, p, key, credentialID)
		return nil, err
	}
	return bound, nil
}

func (s *kvStore) CreateClientCredential(ctx context.Context, id string) (*ClientCredential, error) {
	return s.createClientCredential(ctx, id, uuid.NewString(), nil)
}

func (s *kvStore) createClientCredential(ctx context.Context, id, credentialID string, o *pendingOutcome) (*ClientCredential, error) {
	const op = "create client credential"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	if err := s.credentialsOpen(); err != nil {
		return nil, err
	}
	ctx = tenant.WithTenantID(ctx, tenantID)
	if err := s.secretsReady(ctx); err != nil {
		return nil, err
	}
	if _, _, err := read(ctx, kv, tenantID, id, op); err != nil {
		return nil, err
	}
	raw := make([]byte, secretSize)
	defer secure.Wipe(raw)
	if _, err := rand.Read(raw); err != nil {
		return nil, &StoreError{Op: op, Detail: "generate secret", Err: err}
	}
	secret := make([]byte, base64.RawURLEncoding.EncodedLen(len(raw)))
	defer secure.Wipe(secret)
	base64.RawURLEncoding.Encode(secret, raw)

	c := Credential{ID: credentialID, Kind: CredentialClient}
	c.SecretRef = secretName(id, c.ID)
	// The secret goes first: a record never names a secret that was not
	// stored. What a failure after it leaves is removed.
	if err := s.secrets.CredentialStore(ctx, c.SecretRef, slices.Clone(secret)); err != nil {
		s.dropSecret(ctx, c)
		return nil, &StoreError{Op: op, Detail: "store secret", Err: err}
	}
	p, err := s.addCredential(ctx, kv, tenantID, id, op, c, o)
	if err != nil {
		// The write may have been applied before its answer was lost. The
		// secret goes either way: the caller never got it.
		s.dropSecret(ctx, c)
		return nil, err
	}
	return &ClientCredential{
		ServicePrincipal: p,
		CredentialID:     c.ID,
		ClientID:         clientID(tenantID, id, c.ID),
		Secret:           string(secret),
	}, nil
}

func (s *kvStore) Unbind(ctx context.Context, id, credentialID string) (*ServicePrincipal, error) {
	return s.unbind(ctx, id, credentialID, nil)
}

func (s *kvStore) unbind(ctx context.Context, id, credentialID string, o *pendingOutcome) (*ServicePrincipal, error) {
	const op = "unbind credential"
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	if credentialID == "" {
		return nil, &ValidationError{Field: "credential_id", Reason: "must not be empty"}
	}
	return change(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
		i := slices.IndexFunc(p.Credentials, func(c Credential) bool { return c.ID == credentialID })
		if i < 0 {
			return &CredentialNotFoundError{ID: credentialID, PrincipalID: id}
		}
		// What makes the credential work goes first: an interrupted unbind
		// leaves an entry that proves nothing and that a retry finds.
		if err := s.revoke(ctx, kv, p, p.Credentials[i:i+1], op); err != nil {
			return err
		}
		p.Credentials = slices.Delete(p.Credentials, i, i+1)
		p.owe(o, credentialID)
		return nil
	})
}

// addCredential writes c, and the change's outcome o, to the record of id.
func (s *kvStore) addCredential(ctx context.Context, kv kvstore.AtomicKVStore, tenantID, id, op string, c Credential, o *pendingOutcome) (*ServicePrincipal, error) {
	return change(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
		if len(p.Credentials) >= maxCredentials {
			return &ValidationError{Field: "credentials", Reason: "at most " + strconv.Itoa(maxCredentials) + " on one service principal"}
		}
		if c.Kind == CredentialCertificate && p.certificate(c.Issuer, c.Name) != nil {
			return &CertificateBoundError{Name: c.Name, Issuer: c.Issuer}
		}
		// The claim is read after the record: when the binding was made and
		// removed again since it was taken, it is gone.
		if c.Kind == CredentialCertificate {
			held, err := holdsClaim(ctx, kv, p, &c, op)
			if err != nil {
				return err
			}
			if !held {
				return &ConflictError{ID: id}
			}
		}
		c.CreatedAt = time.Now().UTC()
		p.Credentials = append(p.Credentials, c)
		p.owe(o, c.ID)
		return nil
	})
}

// change applies edit to the record of id as an update of it.
func change(ctx context.Context, kv kvstore.AtomicKVStore, tenantID, id, op string, edit func(*ServicePrincipal) error) (*ServicePrincipal, error) {
	return rewrite(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
		if err := edit(p); err != nil {
			return err
		}
		p.UpdatedAt = time.Now().UTC()
		return nil
	})
}

// rewrite applies edit to the record of id and swaps it in, reading it again
// when another write came first.
func rewrite(ctx context.Context, kv kvstore.AtomicKVStore, tenantID, id, op string, edit func(*ServicePrincipal) error) (*ServicePrincipal, error) {
	for range writeAttempts {
		p, base, err := read(ctx, kv, tenantID, id, op)
		if err != nil {
			return nil, err
		}
		if err := edit(p); err != nil {
			return nil, err
		}
		next, err := encode(p)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "marshal", Err: err}
		}
		swapped, err := kv.CompareAndSwap(ctx, primaryKey(tenantID, id), base, next)
		if err != nil {
			return nil, &StoreError{Op: op, Detail: "swap record", Err: err}
		}
		if swapped {
			return p, nil
		}
	}
	return nil, &ConflictError{ID: id}
}

// revoke removes what makes creds prove p: a certificate's claim, a client
// credential's secret. One already gone is not an error.
func (s *kvStore) revoke(ctx context.Context, kv kvstore.AtomicKVStore, p *ServicePrincipal, creds []Credential, op string) error {
	for _, c := range creds {
		switch c.Kind {
		case CredentialCertificate:
			if _, err := kv.CompareAndDelete(ctx, certificateKey(p.TenantID, c.Issuer, c.Name), certificateClaim(p.ID, c.ID)); err != nil {
				return &StoreError{Op: op, Detail: "release certificate", Err: err}
			}
		case CredentialClient:
			if s.secrets == nil {
				return ErrNoSecretStore
			}
			err := s.secrets.CredentialDelete(tenant.WithTenantID(ctx, p.TenantID), c.SecretRef)
			if err != nil && !errors.Is(err, credentials.ErrCredentialNotFound) {
				return &StoreError{Op: op, Detail: "delete secret", Err: err}
			}
		default:
			return &StoreError{Op: op, Detail: "unknown kind of credential"}
		}
	}
	return nil
}

// releaseUnbound releases the claim key of a failed bind, unless the record
// holds the binding: a bind whose answer was lost, or a concurrent one.
func (s *kvStore) releaseUnbound(ctx context.Context, kv kvstore.AtomicKVStore, p *ServicePrincipal, key, credentialID string) {
	ctx = context.WithoutCancel(ctx)
	now, _, err := read(ctx, kv, p.TenantID, p.ID, "release certificate")
	var gone *NotFoundError
	if (err != nil && !errors.As(err, &gone)) || now.credentialByID(credentialID) != nil {
		return
	}
	_, _ = kv.CompareAndDelete(ctx, key, certificateClaim(p.ID, credentialID))
}

// holdsClaim reports whether the certificate of c is claimed for that binding
// of p.
func holdsClaim(ctx context.Context, kv kvstore.AtomicKVStore, p *ServicePrincipal, c *Credential, op string) (bool, error) {
	held, err := kv.Get(ctx, certificateKey(p.TenantID, c.Issuer, c.Name))
	if err != nil {
		return false, &StoreError{Op: op, Detail: "claim lookup", Err: err}
	}
	return held != nil && string(held) == string(certificateClaim(p.ID, c.ID)), nil
}

// dropSecret removes the secret of a client credential that was not created.
func (s *kvStore) dropSecret(ctx context.Context, c Credential) {
	_ = s.secrets.CredentialDelete(context.WithoutCancel(ctx), c.SecretRef)
}

func (s *kvStore) credentialsOpen() error {
	if s.credentialGate == nil {
		return nil
	}
	return s.credentialGate()
}

// secretsReady refuses a store that does not keep what it is given: under the
// manual strategy a value waits in one node's memory for a person.
func (s *kvStore) secretsReady(ctx context.Context) error {
	if s.secrets == nil {
		return ErrNoSecretStore
	}
	strategy, err := s.secrets.CredentialStrategy(ctx)
	if err != nil {
		return &StoreError{Op: "client credential", Detail: "credential store", Err: err}
	}
	if strategy != credentials.StrategyBarrier {
		return ErrNoSecretStore
	}
	return nil
}

// certificate returns the record's binding of name and issuer, or nil.
func (p *ServicePrincipal) certificate(issuer, name string) *Credential {
	return p.credential(func(c *Credential) bool {
		return c.Kind == CredentialCertificate && c.Issuer == issuer && c.Name == name
	})
}

func (p *ServicePrincipal) credentialByID(id string) *Credential {
	return p.credential(func(c *Credential) bool { return c.ID == id })
}

func (p *ServicePrincipal) credential(match func(*Credential) bool) *Credential {
	if p == nil {
		return nil
	}
	for i := range p.Credentials {
		if match(&p.Credentials[i]) {
			return &p.Credentials[i]
		}
	}
	return nil
}

// normalizeIssuer returns the lowercase form of an issuer: the hex SHA-256 of
// the issuing CA's SubjectPublicKeyInfo, which a renewed certificate of the
// same key keeps.
func normalizeIssuer(issuer string) (string, error) {
	sum, err := hex.DecodeString(issuer)
	if err != nil || len(sum) != issuerSize {
		return "", &ValidationError{Field: "issuer", Reason: "must be the hex SHA-256 of the issuing CA's public key"}
	}
	return hex.EncodeToString(sum), nil
}

func certificateKey(tenantID, issuer, name string) string {
	return keyPrefixCertificate + tenantID + "/" + issuer + "/" + name
}

// certificateClaim is the value of a claim: the one binding it is held for.
func certificateClaim(principalID, credentialID string) []byte {
	return []byte(principalID + "/" + credentialID)
}

// secretName is what the secret store keeps a client credential's secret under.
func secretName(principalID, credentialID string) string {
	return principalID + "/" + credentialID
}

// clientID names a client credential: its tenant, whose store holds the
// record, the record and the credential.
func clientID(tenantID, principalID, credentialID string) string {
	return tenantID + "/" + principalID + "/" + credentialID
}

// parseClientID splits a client identifier. The two identifiers are UUIDs, so
// a string of any other form is not one.
func parseClientID(id string) (tenantID, principalID, credentialID string, ok bool) {
	rest, credentialID, found := cutLast(id)
	if !found {
		return "", "", "", false
	}
	tenantID, principalID, found = cutLast(rest)
	if !found || tenantID == "" || uuid.Validate(principalID) != nil || uuid.Validate(credentialID) != nil {
		return "", "", "", false
	}
	return tenantID, principalID, credentialID, true
}

func cutLast(s string) (before, after string, found bool) {
	i := strings.LastIndexByte(s, '/')
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+1:], true
}
