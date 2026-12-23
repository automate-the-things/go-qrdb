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

package rest

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// mock_user_auth_factor_service_test.go holds mockUserAuthFactorService, the
// package's shared service.UserAuthFactorServicer double.
//
// It carries NO build constraint on purpose. The double used to live in
// rest_new_coverage_test.go, which is `!integration`, while
// user_auth_factor_login_enrich_test.go consumes it under no constraint at all.
// Under BUILD_TAGS+integration the type vanished and the package stopped
// typechecking (#203, the shape #178 first hit). A test helper's constraint
// must be a SUPERSET of every caller's; the union of this one's callers is
// unconstrained, so this file is too.

type mockUserAuthFactorService struct {
	addFn                func(ctx context.Context, userID uint64, factor *auth.AuthFactor) error
	listFn               func(ctx context.Context, userID uint64) ([]*auth.AuthFactor, error)
	getFn                func(ctx context.Context, factorID string) (*auth.AuthFactor, error)
	lookupByCredentialFn func(ctx context.Context, t auth.AuthFactorType, key []byte) (*auth.AuthFactor, error)
	removeFn             func(ctx context.Context, factorID string, force bool) error
	deleteFn             func(ctx context.Context, factorID string, force bool) error
	rotateFn             func(ctx context.Context, oldID string, newFactor *auth.AuthFactor) error
	relabelFn            func(ctx context.Context, factorID string, label string) error
	markUsedFn           func(ctx context.Context, factorID string, ts time.Time) error
	addConditionalFn     func(ctx context.Context, userID uint64, factor *auth.AuthFactor, cond auth.FactorAddCondition) (uint64, error)
	factorSetVersionFn   func(ctx context.Context, userID uint64) (uint64, error)
}

var _ service.UserAuthFactorServicer = (*mockUserAuthFactorService)(nil)

func (m *mockUserAuthFactorService) Add(ctx context.Context, userID uint64, factor *auth.AuthFactor) error {
	if m.addFn != nil {
		return m.addFn(ctx, userID, factor)
	}
	return nil
}

func (m *mockUserAuthFactorService) List(ctx context.Context, userID uint64) ([]*auth.AuthFactor, error) {
	if m.listFn != nil {
		return m.listFn(ctx, userID)
	}
	return nil, nil
}

func (m *mockUserAuthFactorService) Get(ctx context.Context, factorID string) (*auth.AuthFactor, error) {
	if m.getFn != nil {
		return m.getFn(ctx, factorID)
	}
	return &auth.AuthFactor{ID: factorID}, nil
}

func (m *mockUserAuthFactorService) LookupByCredentialKey(ctx context.Context, t auth.AuthFactorType, key []byte) (*auth.AuthFactor, error) {
	if m.lookupByCredentialFn != nil {
		return m.lookupByCredentialFn(ctx, t, key)
	}
	return &auth.AuthFactor{ID: "factor-1", UserID: 42, Type: t}, nil
}

func (m *mockUserAuthFactorService) Remove(ctx context.Context, factorID string, force bool) error {
	if m.removeFn != nil {
		return m.removeFn(ctx, factorID, force)
	}
	return nil
}

func (m *mockUserAuthFactorService) Delete(ctx context.Context, factorID string, force bool) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, factorID, force)
	}
	return nil
}

func (m *mockUserAuthFactorService) Rotate(ctx context.Context, oldID string, newFactor *auth.AuthFactor) error {
	if m.rotateFn != nil {
		return m.rotateFn(ctx, oldID, newFactor)
	}
	return nil
}

func (m *mockUserAuthFactorService) Relabel(ctx context.Context, factorID string, label string) error {
	if m.relabelFn != nil {
		return m.relabelFn(ctx, factorID, label)
	}
	return nil
}

func (m *mockUserAuthFactorService) MarkUsed(ctx context.Context, factorID string, ts time.Time) error {
	if m.markUsedFn != nil {
		return m.markUsedFn(ctx, factorID, ts)
	}
	return nil
}

func (m *mockUserAuthFactorService) AddConditional(ctx context.Context, userID uint64, factor *auth.AuthFactor, cond auth.FactorAddCondition) (uint64, error) {
	if m.addConditionalFn != nil {
		return m.addConditionalFn(ctx, userID, factor, cond)
	}
	return 0, nil
}

func (m *mockUserAuthFactorService) FactorSetVersion(ctx context.Context, userID uint64) (uint64, error) {
	if m.factorSetVersionFn != nil {
		return m.factorSetVersionFn(ctx, userID)
	}
	return 0, nil
}
