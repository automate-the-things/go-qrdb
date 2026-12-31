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

package credentials

import (
	"context"
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// ServicePrincipalKeyPrefix holds the secrets of service principals' client
// credentials (pkg/serviceprincipal), sealed like every credential value. They
// are records beside the named credentials, not named credentials: a name may
// be any non-blank string, so no name could be kept from a caller who already
// uses it, while no name leads to a key under this prefix. pkg/service
// hard-confines it.
const ServicePrincipalKeyPrefix = "__sys:credential-service-principal/"

// layoutSecretSource is the source segment of the settlement records of
// service principals' secrets under LayoutMovedPrefix: no source id is a word.
const layoutSecretSource = "service-principal"

// ServicePrincipalSecrets reads and writes the secrets under
// ServicePrincipalKeyPrefix. A ref names one secret and is never used again
// for another.
type ServicePrincipalSecrets struct{ s *CredentialService }

// NewServicePrincipalSecrets returns the secrets of service principals in s's
// store.
func NewServicePrincipalSecrets(s *CredentialService) ServicePrincipalSecrets {
	return ServicePrincipalSecrets{s: s}
}

// admit starts an operation on ref. The manual strategy keeps no records, so
// it holds no such secret.
func (p ServicePrincipalSecrets) admit(ctx context.Context, ref string) (release func(), err error) {
	release, err = p.s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	if err := validateName(ref); err != nil {
		release()
		return nil, err
	}
	if p.s.strategy != StrategyBarrier {
		release()
		return nil, ErrInvalidStrategy
	}
	return release, nil
}

// Store writes value as the secret ref.
func (p ServicePrincipalSecrets) Store(ctx context.Context, ref string, value []byte) error {
	release, err := p.admit(ctx, ref)
	if err != nil {
		return err
	}
	defer release()
	if err := validateValue(value); err != nil {
		return err
	}
	if err := p.s.store.Put(ctx, ServicePrincipalKeyPrefix+ref, value); err != nil {
		return &OperationError{Op: "store service principal secret", Cause: err}
	}
	p.s.emitAudit(ctx, "store", ServicePrincipalKeyPrefix+ref, nil)
	return nil
}

// Retrieve returns the secret ref in protected memory. The caller owns the
// buffer and must Destroy it. Only a store that answers "no such key" yields
// ErrCredentialNotFound.
func (p ServicePrincipalSecrets) Retrieve(ctx context.Context, ref string) (*secure.Buffer, error) {
	release, err := p.admit(ctx, ref)
	if err != nil {
		return nil, err
	}
	defer release()
	value, err := p.s.store.Get(ctx, ServicePrincipalKeyPrefix+ref)
	if err != nil {
		return nil, readFailure("retrieve service principal secret", err, ErrCredentialNotFound)
	}
	return bufferFromHeap(value)
}

// Delete removes the secret ref, or returns ErrCredentialNotFound.
func (p ServicePrincipalSecrets) Delete(ctx context.Context, ref string) error {
	release, err := p.admit(ctx, ref)
	if err != nil {
		return err
	}
	defer release()
	const op = "delete service principal secret"
	held, err := holdsKey(ctx, p.s.store, ServicePrincipalKeyPrefix+ref)
	if err != nil {
		return &OperationError{Op: op, Cause: err}
	}
	if !held {
		return ErrCredentialNotFound
	}
	if err := p.s.store.Delete(ctx, ServicePrincipalKeyPrefix+ref); err != nil {
		return &OperationError{Op: op, Cause: err}
	}
	p.s.emitAudit(ctx, "delete", ServicePrincipalKeyPrefix+ref, nil)
	return nil
}

// moveServicePrincipalSecrets moves every service principal's secret from from
// into to. A ref names one secret for good, so there is no conflict to report:
// the copy and its settlement record are written in one guarded batch, and a
// batch refused found one of the two, so the secret is in to or was there and
// is deleted. Either way the source copy goes.
func moveServicePrincipalSecrets(ctx context.Context, from, to Store) error {
	keys, err := from.List(ctx, ServicePrincipalKeyPrefix)
	if err != nil {
		return err
	}
	for _, key := range keys {
		value, err := from.Get(ctx, key)
		if errors.Is(err, seal.ErrSecretNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		settled := LayoutMovedPrefix + layoutSecretSource + "/" + strings.TrimPrefix(key, ServicePrincipalKeyPrefix)
		_, err = to.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{{Key: key}, {Key: settled}},
			[]kvstore.KV{{Key: key, Value: value}, {Key: settled, Value: []byte("1")}})
		clear(value)
		if err != nil {
			return err
		}
		if err := from.Delete(ctx, key); err != nil {
			return err
		}
	}
	return nil
}
