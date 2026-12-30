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
	"context"
	"io"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// DEKServicer is the business-logic interface for the per-tenant DEK
// keyring, shared by every transport.
//
// Every method takes the tenant the request names, which may be empty. The
// tenant actually acted on is ALWAYS the caller's own — the tenant bound to
// ctx by authentication, or the system tenant for an unbound in-process
// caller. A request naming any other tenant is refused with
// *dek.CrossTenantError, including from the system tenant: the
// system-tenant rule that lifts self-scope permissions across tenants does
// not reach another tenant's keys.
type DEKServicer interface {
	// Status reports the versions of the caller's named key keyName, or of
	// its default keyring when keyName is empty. It never returns keys.
	Status(ctx context.Context, tenantID, keyName string) (*dek.Status, error)

	// Rotate adds a version to the named key keyName, or to the default
	// keyring when keyName is empty, and makes it current.
	Rotate(ctx context.Context, tenantID, keyName string) (*dek.Status, error)

	// Retire destroys an old key version. The current version is refused.
	Retire(ctx context.Context, tenantID string, version uint64) (*dek.Status, error)

	// Encrypt seals plaintext under the current version of the named key
	// keyName, or of the default keyring when keyName is empty, binding aad.
	Encrypt(ctx context.Context, tenantID, keyName string, plaintext, aad []byte) (*dek.Sealed, error)

	// Decrypt opens a ciphertext sealed for the same tenant, key name and
	// aad; the empty keyName is the default keyring.
	Decrypt(ctx context.Context, tenantID, keyName string, ciphertext, aad []byte) (*dek.Opened, error)

	// Rewrap re-seals a ciphertext under the current version without
	// returning its plaintext.
	Rewrap(ctx context.Context, tenantID string, ciphertext, aad []byte) (*dek.Rewrapped, error)

	// CreateKey creates the named key keyName at version 1, beside the
	// tenant's default keyring. A taken name is *dek.KeyExistsError; a
	// provider without named keys answers *dek.UnsupportedError. It never
	// returns key material.
	CreateKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error)

	// ListKeys lists the caller's named keys, sorted by name; the default
	// keyring is not among them. It never returns key material.
	ListKeys(ctx context.Context, tenantID string) ([]dek.KeyInfo, error)

	// DisableKey disables the named key keyName and returns its status. From
	// then on Encrypt, Decrypt and Rotate under that name return
	// *dek.KeyDisabledError. The default keyring cannot be disabled: an empty
	// keyName is *dek.InvalidInputError.
	DisableKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error)

	// DestroyKey destroys the key of every version of the named key keyName
	// and returns the status of the tombstone it leaves; the name stays
	// taken. It is irreversible. An empty keyName is *dek.InvalidInputError.
	// The software keyring removes the earlier revisions of the key's record
	// in the same step, and destroys nothing when it cannot; destroying a
	// destroyed key runs the step again.
	DestroyKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error)

	// RewrapKey wraps the key of one version of the named key keyName, or of
	// the default keyring when keyName is empty, again under the currently
	// configured wrapping key and returns the key's status. The key does not
	// change, so its ciphertexts still decrypt. A replacement that loses to a
	// concurrent change is *dek.ConcurrentUpdateError; a provider that is no
	// dek.KeyRewrapper answers *dek.UnsupportedError.
	RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*dek.Status, error)
}

// DEKService implements DEKServicer over a dek.Provider: the software
// dek.Keyring by default, or a composer's device-backed engine.
type DEKService struct {
	provider    dek.Provider
	audit       audit.AuditLogger
	auditPolicy audit.FailurePolicy
}

// Compile-time interface check.
var _ DEKServicer = (*DEKService)(nil)

// NewDEKService returns a DEKService over provider, with opts applied. Without
// WithDEKAudit the destroy of a named key is not recorded.
func NewDEKService(provider dek.Provider, opts ...func(*DEKService)) (*DEKService, error) {
	if provider == nil {
		return nil, &dek.InvalidInputError{Op: "NewDEKService", Field: "provider"}
	}
	s := &DEKService{provider: provider}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// Close releases the underlying provider's resources when it holds any. For
// the software dek.Keyring that is the cached "software" key-wrap provider, if
// it ever resolved one; mirrors BackupService.Close for the identical reason:
// constructing the provider fresh on every call would leak one open directory
// file descriptor per call. A provider with nothing to release needs no Close.
func (s *DEKService) Close() error {
	if c, ok := s.provider.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// Status implements DEKServicer. The empty keyName is the default keyring;
// any other name is routed to the provider's dek.NamedProvider.
func (s *DEKService) Status(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if keyName == "" {
		return s.provider.Status(ctx, t)
	}
	np, err := s.named("KeyStatus")
	if err != nil {
		return nil, err
	}
	return np.KeyStatus(ctx, t, keyName)
}

// Rotate implements DEKServicer. The empty keyName is the default keyring.
func (s *DEKService) Rotate(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if keyName == "" {
		return s.provider.Rotate(ctx, t)
	}
	np, err := s.named("RotateKey")
	if err != nil {
		return nil, err
	}
	return np.RotateKey(ctx, t, keyName)
}

// Retire implements DEKServicer.
func (s *DEKService) Retire(ctx context.Context, tenantID string, version uint64) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return s.provider.Retire(ctx, t, version)
}

// Encrypt implements DEKServicer. The empty keyName is the default keyring.
func (s *DEKService) Encrypt(ctx context.Context, tenantID, keyName string, plaintext, aad []byte) (*dek.Sealed, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if keyName == "" {
		return s.provider.Encrypt(ctx, t, plaintext, aad)
	}
	np, err := s.named("EncryptKey")
	if err != nil {
		return nil, err
	}
	return np.EncryptKey(ctx, t, keyName, plaintext, aad)
}

// Decrypt implements DEKServicer. The empty keyName is the default keyring.
func (s *DEKService) Decrypt(ctx context.Context, tenantID, keyName string, ciphertext, aad []byte) (*dek.Opened, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if keyName == "" {
		return s.provider.Decrypt(ctx, t, ciphertext, aad)
	}
	np, err := s.named("DecryptKey")
	if err != nil {
		return nil, err
	}
	return np.DecryptKey(ctx, t, keyName, ciphertext, aad)
}

// Rewrap implements DEKServicer.
func (s *DEKService) Rewrap(ctx context.Context, tenantID string, ciphertext, aad []byte) (*dek.Rewrapped, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return s.provider.Rewrap(ctx, t, ciphertext, aad)
}

// CreateKey implements DEKServicer.
func (s *DEKService) CreateKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	np, err := s.named("CreateKey")
	if err != nil {
		return nil, err
	}
	return np.CreateKey(ctx, t, keyName)
}

// ListKeys implements DEKServicer.
func (s *DEKService) ListKeys(ctx context.Context, tenantID string) ([]dek.KeyInfo, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	np, err := s.named("ListKeys")
	if err != nil {
		return nil, err
	}
	return np.ListKeys(ctx, t)
}

// DisableKey implements DEKServicer.
func (s *DEKService) DisableKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	np, err := s.named("DisableKey")
	if err != nil {
		return nil, err
	}
	return np.DisableKey(ctx, t, keyName)
}

// DestroyKey implements DEKServicer. The destroy is recorded before it runs --
// a record that cannot be written refuses it under audit.FailClosed -- and
// its outcome after.
func (s *DEKService) DestroyKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	np, err := s.named("DestroyKey")
	if err != nil {
		return nil, err
	}
	settle, err := s.beginDestroyAudit(ctx, t, keyName)
	if err != nil {
		return nil, err
	}
	st, err := np.DestroyKey(ctx, t, keyName)
	settle(err)
	return st, err
}

// RewrapKey implements DEKServicer.
func (s *DEKService) RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*dek.Status, error) {
	t, err := dekTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	kr, ok := s.provider.(dek.KeyRewrapper)
	if !ok {
		return nil, &dek.UnsupportedError{Op: "RewrapKey"}
	}
	return kr.RewrapKey(ctx, t, keyName, version)
}

// named returns the provider's named-key interface. A composer's device that
// does not implement dek.NamedProvider answers every named-key call with
// *dek.UnsupportedError, naming the operation op.
func (s *DEKService) named(op string) (dek.NamedProvider, error) {
	np, ok := s.provider.(dek.NamedProvider)
	if !ok {
		return nil, &dek.UnsupportedError{Op: op}
	}
	return np, nil
}

// dekTenant resolves the tenant a keyring request acts on: the caller's own,
// whatever the request names. Unlike tenant.EffectiveTenant there is no
// system-tenant exception.
func dekTenant(ctx context.Context, requested string) (string, error) {
	caller := tenant.FromContext(ctx)
	if requested == "" || tenantid.Normalize(requested) == caller {
		return caller, nil
	}
	return "", &dek.CrossTenantError{CallerTenant: caller, RequestedTenant: requested}
}
