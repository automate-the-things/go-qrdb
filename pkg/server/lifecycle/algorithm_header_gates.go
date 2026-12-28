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

package lifecycle

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// unsealCheckGatedBook is a tenant.BarrierInitBook that replicates a Shamir
// statement, which carries the unseal key check value with its algorithm
// header, only once every member reads that form. Every other statement passes
// through: it carries no check value.
type unsealCheckGatedBook struct {
	tenant.BarrierInitBook
	// required refuses with *feature.NotActiveError until
	// featuregate.UnsealCheckAlgorithmHeader is active; nil gates nothing.
	required func() error
}

// gateUnsealCheck returns book behind the unseal-check-algorithm-header
// activation of host's cluster. A standalone node, whose groups hold only this
// binary, gates nothing.
func gateUnsealCheck(book tenant.BarrierInitBook, host service.Host) tenant.BarrierInitBook {
	return unsealCheckGatedBook{
		BarrierInitBook: book,
		required:        featureRequired(host, featuregate.UnsealCheckAlgorithmHeader),
	}
}

func (b unsealCheckGatedBook) check() error {
	if b.required == nil {
		return nil
	}
	return b.required()
}

// ClaimTenantShamirInit implements tenant.BarrierInitBook. A refused claim
// records nothing, and the node keeps its prepared split for a later one.
func (b unsealCheckGatedBook) ClaimTenantShamirInit(ctx context.Context, tenantID string, prepared *seal.ShamirInitParams, statement []byte) error {
	if err := b.check(); err != nil {
		return err
	}
	return b.BarrierInitBook.ClaimTenantShamirInit(ctx, tenantID, prepared, statement)
}

// PrepareTenantInit implements tenant.BarrierInitBook. It refuses a Shamir
// statement that could not be claimed yet before the owner is asked to sign it.
func (b unsealCheckGatedBook) PrepareTenantInit(tenantID string, strategyID seal.StrategyID, keyRef string, prepared *seal.ShamirInitParams, signerSPKI []byte, issuedAt time.Time) (statement, message []byte, err error) {
	if prepared != nil {
		if err := b.check(); err != nil {
			return nil, nil, err
		}
	}
	return b.BarrierInitBook.PrepareTenantInit(tenantID, strategyID, keyRef, prepared, signerSPKI, issuedAt)
}
