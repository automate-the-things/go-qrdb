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

package secret

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	credentialScheme = "credential"
	// #nosec G101 -- URI scheme prefix for indirect references, not a credential.
	credentialPrefix = "credential://"
)

// CredentialRetrieveFunc is a function that retrieves a named credential's
// value in protected memory. It is the primitive backing type for
// CredentialResolver.
//
// Ownership: the returned buffer belongs to the CALLER, who must Destroy it on
// every path. An implementation must return a buffer that retains no alias to
// storage it keeps. CredentialResolver.Resolve honours this: it seals the
// buffer into the SecretValue, which consumes it whether or not sealing
// succeeded.
type CredentialRetrieveFunc func(ctx context.Context, name string) (*secure.Buffer, error)

// CredentialRetriever is the minimal interface required to retrieve a named
// credential. It is satisfied by service.CredentialServicer from pkg/service
// without creating an import cycle (pkg/service would eventually import
// pkg/secret for the ResolverRegistry and ConfigProcessor).
type CredentialRetriever interface {
	CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error)
}

// CredentialResolver resolves "credential://<name>" URIs to named credential
// values stored in the qrdb credential store.
type CredentialResolver struct {
	retrieve CredentialRetrieveFunc
}

// Compile-time interface check.
var _ SecretResolver = (*CredentialResolver)(nil)

// NewCredentialResolver constructs a CredentialResolver backed by retrieve.
func NewCredentialResolver(retrieve CredentialRetrieveFunc) *CredentialResolver {
	return &CredentialResolver{retrieve: retrieve}
}

// Scheme returns the URI scheme this resolver handles.
func (r *CredentialResolver) Scheme() string { return credentialScheme }

// CanResolve reports whether raw is a "credential://" URI.
func (r *CredentialResolver) CanResolve(raw string) bool {
	return strings.HasPrefix(raw, credentialPrefix)
}

// Resolve strips the "credential://" prefix, looks up the named credential
// via the configured retrieve function, and returns the result as a
// SecretValue with StrategyCredential.
//
// Returns ErrNilContext for a nil ctx.
// Returns ResolutionFailedError when the retrieve function is nil.
// Returns InvalidSecretURIError when the name after stripping the prefix is empty.
// Returns SecretNotFoundError when the named credential does not exist.
// Returns ResolutionFailedError{Scheme:"credential"} when retrieve otherwise fails.
func (r *CredentialResolver) Resolve(ctx context.Context, raw string) (*SecretValue, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if r.retrieve == nil {
		return nil, &ResolutionFailedError{
			Scheme: credentialScheme,
			Raw:    raw,
			Err:    errNilRetrieve,
		}
	}
	name := strings.TrimPrefix(raw, credentialPrefix)
	if name == "" {
		return nil, &InvalidSecretURIError{Raw: raw}
	}
	buf, err := r.retrieve(ctx, name)
	if err != nil {
		// A retrieve that fails may still hand back a buffer: it is
		// destroyed, so no copy of the value outlives the failure.
		if buf != nil {
			buf.Destroy()
		}
		// A missing credential is a distinct, expected condition; surface it as a
		// typed SecretNotFoundError so callers can tell "no such credential" apart
		// from a backend failure.
		if errors.Is(err, credentials.ErrCredentialNotFound) {
			return nil, &SecretNotFoundError{Scheme: credentialScheme, Name: name}
		}
		return nil, &ResolutionFailedError{Scheme: credentialScheme, Raw: raw, Err: err}
	}
	// NewSecretValueFromBuffer seals buf straight out of protected memory and
	// destroys it, whether or not sealing succeeded.
	sv, sealErr := NewSecretValueFromBuffer(ctx, raw, buf, StrategyCredential)
	if sealErr != nil {
		return nil, &ResolutionFailedError{Scheme: credentialScheme, Raw: raw, Err: sealErr}
	}
	return sv, nil
}

// CredentialResolverFromServicer constructs a CredentialResolver backed by
// svc.CredentialRetrieveBuffer. Any concrete type that satisfies CredentialRetriever
// — including service.CredentialServicer from pkg/service — may be passed.
func CredentialResolverFromServicer(svc CredentialRetriever) *CredentialResolver {
	return NewCredentialResolver(svc.CredentialRetrieveBuffer)
}

// NewTenantScopedCredentialRetrieve returns a CredentialRetrieveFunc that
// reads a named credential from the caller's tenant store when the request
// context carries a tenant ID, and from the system store only when it
// carries none.
//
// tenantIDFromCtx reports the request's tenant; nil means tenant.FromContext.
// An empty ID or the system tenant's ID selects the system store, system.
//
// A tenant request reads the tenant's own store and nothing else: the
// tenant's home store (homes) kept under the tenant's own barrier from
// registry, derived from system with credentials.CredentialService.ForTenant,
// the same store the credential service's verbs reach for that tenant. A
// strict tenant's values therefore stay under the tenant's own key. A tenant
// with no barrier of its own (an unknown tenant included), a sealed tenant
// barrier, a nil registry or a nil homes fails with
// ErrTenantCredentialStoreUnavailable and never falls back to the system
// store. A nil system fails every request with ErrNilSystemCredentialService.
//
// The tenant's store is derived on every call: a tenant barrier can be
// replaced during a rekey and a tenant home can move, so a cached store could
// read through a stale barrier.
//
// Compared with the export removed in #1548: systemSvc CredentialRetriever is
// now system *credentials.CredentialService, since a tenant store is derived
// from the system service; homes tenant.HomeStoreSource is new, since a
// tenant's credentials live in its home store; the logger is gone, since the
// derived store logs through the system service's logger.
func NewTenantScopedCredentialRetrieve(
	registry *seal.BarrierRegistry,
	homes tenant.HomeStoreSource,
	system *credentials.CredentialService,
	tenantIDFromCtx func(context.Context) (string, bool),
) CredentialRetrieveFunc {
	return func(ctx context.Context, name string) (*secure.Buffer, error) {
		if ctx == nil {
			return nil, ErrNilContext
		}
		if system == nil {
			return nil, ErrNilSystemCredentialService
		}
		tenantID := requestTenantID(ctx, tenantIDFromCtx)
		if tenantID == "" {
			return system.RetrieveCredentialBuffer(ctx, name)
		}
		store, err := tenantCredentialStore(ctx, registry, homes, system, tenantID)
		if err != nil {
			return nil, err
		}
		return store.RetrieveCredentialBuffer(ctx, name)
	}
}

// requestTenantID returns the tenant ID a request carries, or "" for a
// system-scope request.
func requestTenantID(ctx context.Context, tenantIDFromCtx func(context.Context) (string, bool)) string {
	var tenantID string
	if tenantIDFromCtx == nil {
		tenantID = tenant.FromContext(ctx)
	} else if id, ok := tenantIDFromCtx(ctx); ok {
		tenantID = tenantid.Normalize(id)
	}
	if tenantid.IsSystem(tenantID) {
		return ""
	}
	return tenantID
}

// tenantCredentialStore derives tenantID's own credential store from system:
// the tenant's home store under the tenant's own barrier.
func tenantCredentialStore(
	ctx context.Context,
	registry *seal.BarrierRegistry,
	homes tenant.HomeStoreSource,
	system *credentials.CredentialService,
	tenantID string,
) (*credentials.CredentialService, error) {
	if registry == nil {
		return nil, fmt.Errorf("%w: tenant %q: no barrier registry", ErrTenantCredentialStoreUnavailable, tenantID)
	}
	tb, err := registry.GetTenant(tenantID)
	if err != nil {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrTenantCredentialStoreUnavailable, tenantID, err)
	}
	if tb.IsSealed() {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrTenantCredentialStoreUnavailable, tenantID, seal.ErrBarrierSealed)
	}
	if homes == nil {
		return nil, fmt.Errorf("%w: tenant %q: no home store source", ErrTenantCredentialStoreUnavailable, tenantID)
	}
	kv, err := homes.HomeStore(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrTenantCredentialStoreUnavailable, tenantID, err)
	}
	home, err := credentials.NewKVStore(kv)
	if err != nil {
		return nil, fmt.Errorf("%w: tenant %q: %w", ErrTenantCredentialStoreUnavailable, tenantID, err)
	}
	return system.ForTenant(ctx, home, tb.Barrier())
}
