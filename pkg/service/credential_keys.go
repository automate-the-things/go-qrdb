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
	"errors"
	"slices"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CredentialKeyServicer is the transport-neutral surface of the credential
// data-key verbs. Both act for the system tenant alone, on the system store
// and on the store of every tenant. CredentialService implements it.
type CredentialKeyServicer interface {
	// RewrapCredentialKey replaces this node's wrapping of each store's data
	// key with one the node's own KeyWrapper makes now. A store that fails is
	// reported and the others are still done; the call may be repeated.
	RewrapCredentialKey(ctx context.Context) error

	// CredentialKeyStatus returns each member's wrapping of each store's
	// data key: the wrapper's name and the time, never key material. It
	// fails when any store cannot be read, naming its tenant.
	CredentialKeyStatus(ctx context.Context) ([]credentials.CredentialKeyWrapping, error)
}

var _ CredentialKeyServicer = (*CredentialService)(nil)

// CredentialKeys returns svc's data-key verbs, or
// credentials.ErrStrategyNotSupported when svc does not serve them.
func CredentialKeys(svc CredentialServicer) (CredentialKeyServicer, error) {
	ks, ok := svc.(CredentialKeyServicer)
	if !ok {
		return nil, credentials.ErrStrategyNotSupported
	}
	return ks, nil
}

// RewrapCredentialKey implements CredentialKeyServicer.
func (s *CredentialService) RewrapCredentialKey(ctx context.Context) error {
	return s.eachKeyring(ctx, "rewrap the credential data key",
		func(ctx context.Context, c *credentials.CredentialService) error {
			return c.RewrapCredentialKey(ctx)
		})
}

// CredentialKeyStatus implements CredentialKeyServicer. The wrappings of the
// system store name no tenant.
func (s *CredentialService) CredentialKeyStatus(ctx context.Context) ([]credentials.CredentialKeyWrapping, error) {
	out := []credentials.CredentialKeyWrapping{}
	err := s.eachKeyring(ctx, "read the credential key status",
		func(ctx context.Context, c *credentials.CredentialService) error {
			st, err := c.CredentialKeyStatus(ctx)
			for _, w := range st {
				if tenantid.IsSystem(w.TenantID) {
					w.TenantID = ""
				}
				out = append(out, w)
			}
			return err
		})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// DataKeyForMember returns the data key of tenantID's store for its delivery
// to the member at node, which the caller has already authenticated and
// admitted. It is not part of CredentialServicer: no transport serves it.
func (s *CredentialService) DataKeyForMember(ctx context.Context, tenantID, node string) ([]byte, error) {
	ctx = tenant.WithTenantID(ctx, tenantID)
	c, err := s.boundedStore(ctx)
	if err != nil {
		return nil, err
	}
	return c.DataKeyForMember(ctx, node)
}

// eachKeyring runs fn on every store that keeps a data key: the system
// store, then each tenant's under that tenant's context. A tenant with no
// dedicated barrier keeps no store and is passed over. A sealed tenant is an
// error, not passed over: its wrapping may still need the wrapper the
// operator is about to retire.
func (s *CredentialService) eachKeyring(ctx context.Context, op string, fn func(context.Context, *credentials.CredentialService) error) error {
	if caller := tenant.FromContext(ctx); !tenantid.IsSystem(caller) {
		return &tenant.PlatformOperatorRequiredError{IdentityTenantID: caller, Op: op}
	}
	sysErr := fn(ctx, s.creds)
	if s.tenants == nil {
		return sysErr
	}
	var errs []error
	visited := false
	ids := s.tenants.ListTenants()
	slices.Sort(ids)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if tenantid.IsSystem(id) {
			continue
		}
		tctx := tenant.WithTenantID(ctx, id)
		c, err := s.boundedStore(tctx)
		if errors.Is(err, credentials.ErrNoTenantBarrier) {
			continue
		}
		visited = true
		if err == nil {
			err = fn(tctx, c)
		}
		if err != nil {
			errs = append(errs, &credentialTenantKeyError{tenantID: id, cause: err})
		}
	}
	// Under the manual strategy the system store keeps no data key; that is
	// the answer only when no tenant's store has one either.
	if visited && errors.Is(sysErr, credentials.ErrStrategyNotSupported) {
		sysErr = nil
	}
	return errors.Join(append([]error{sysErr}, errs...)...)
}

// credentialTenantKeyError names the tenant whose store a data-key verb
// failed on.
type credentialTenantKeyError struct {
	tenantID string
	cause    error
}

func (e *credentialTenantKeyError) Error() string {
	return "credentials: data key of tenant " + strconv.Quote(e.tenantID) + ": " + e.cause.Error()
}

func (e *credentialTenantKeyError) Unwrap() error { return e.cause }
