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
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// recordingInitBook counts the statements that reach the book behind a gate.
type recordingInitBook struct {
	tenant.BarrierInitBook
	claims, shamirClaims, prepares int
}

func (b *recordingInitBook) ClaimTenantInit(context.Context, string, seal.StrategyID, string, []byte) error {
	b.claims++
	return nil
}

func (b *recordingInitBook) ClaimTenantShamirInit(context.Context, string, *seal.ShamirInitParams, []byte) error {
	b.shamirClaims++
	return nil
}

func (b *recordingInitBook) PrepareTenantInit(string, seal.StrategyID, string, *seal.ShamirInitParams, []byte, time.Time) ([]byte, []byte, error) {
	b.prepares++
	return []byte("statement"), []byte("message"), nil
}

// A cluster in which a member may not read the check value's header yet
// refuses a Shamir statement, at its preparation and at its claim, and takes
// every other one.
func TestGateUnsealCheck_RefusesAShamirStatementBeforeActivation(t *testing.T) {
	ctx := context.Background()
	inner := &recordingInitBook{}
	// Another feature being active does not stand in for this one.
	book := gateUnsealCheck(inner, perNodeBarrierKeysActive)
	prepared := &seal.ShamirInitParams{Threshold: 2}

	refused := func(what string, err error) {
		t.Helper()
		var notActive *feature.NotActiveError
		if !errors.As(err, &notActive) || notActive.Feature != featuregate.UnsealCheckAlgorithmHeader {
			t.Fatalf("%s before activation = %v, want NotActiveError(%s)", what, err, featuregate.UnsealCheckAlgorithmHeader)
		}
	}
	refused("ClaimTenantShamirInit", book.ClaimTenantShamirInit(ctx, "acme", prepared, nil))
	_, _, err := book.PrepareTenantInit("acme", seal.StrategyShamir, "", prepared, nil, time.Time{})
	refused("PrepareTenantInit", err)
	if inner.shamirClaims != 0 || inner.prepares != 0 {
		t.Fatalf("a refused statement reached the book: %+v", inner)
	}

	if err := book.ClaimTenantInit(ctx, "acme", seal.StrategyNone, "", nil); err != nil {
		t.Fatalf("ClaimTenantInit without a check value = %v, want nil", err)
	}
	if _, _, err := book.PrepareTenantInit("acme", seal.StrategyNone, "", nil, nil, time.Time{}); err != nil {
		t.Fatalf("PrepareTenantInit without a check value = %v, want nil", err)
	}
	if inner.claims != 1 || inner.prepares != 1 {
		t.Fatalf("a statement without a check value did not reach the book: %+v", inner)
	}
}

func TestGateUnsealCheck_PassesAShamirStatement(t *testing.T) {
	hosts := map[string]service.Host{
		"active":     gatedHost{enabled: map[feature.Feature]bool{featuregate.UnsealCheckAlgorithmHeader: true}},
		"standalone": newStandaloneHost(),
		"no host":    nil,
	}
	for name, host := range hosts {
		t.Run(name, func(t *testing.T) {
			inner := &recordingInitBook{}
			book := gateUnsealCheck(inner, host)
			prepared := &seal.ShamirInitParams{Threshold: 2}
			if err := book.ClaimTenantShamirInit(context.Background(), "acme", prepared, nil); err != nil {
				t.Fatalf("ClaimTenantShamirInit = %v, want nil", err)
			}
			if _, _, err := book.PrepareTenantInit("acme", seal.StrategyShamir, "", prepared, nil, time.Time{}); err != nil {
				t.Fatalf("PrepareTenantInit = %v, want nil", err)
			}
			if inner.shamirClaims != 1 || inner.prepares != 1 {
				t.Fatalf("the statement did not reach the book: %+v", inner)
			}
		})
	}
}
