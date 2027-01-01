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
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clock/clocktest"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// gatedIndexServicer refuses every create until enabled is set, as the index
// service of a new cluster does until its features are enabled.
type gatedIndexServicer struct {
	mockIndexServicer
	enabled  atomic.Bool
	attempts atomic.Int64
}

func (g *gatedIndexServicer) CreateIndex(ctx context.Context, name, fieldName string, cfg index.IndexConfig) error {
	g.attempts.Add(1)
	if !g.enabled.Load() {
		return &feature.NotActiveError{Feature: featuregate.IndexCatalog, ShardID: 1}
	}
	return g.mockIndexServicer.CreateIndex(ctx, name, fieldName, cfg)
}

// waitDefs is one entity's two indexes.
var waitDefs = []kvstore.EntityIndex{
	{FieldName: "Email", JSONFieldName: "email", Unique: true, CaseSensitive: true},
	{FieldName: "Status", JSONFieldName: "status", CaseSensitive: true},
}

// startRegistration registers waitDefs on idx in the background, timed by the
// returned clock.
func startRegistration(idx *gatedIndexServicer) (*clocktest.Fake, <-chan error) {
	fake := clocktest.New()
	a := &kvStoreAdapter{idx: idx, clk: fake}
	done := make(chan error, 1)
	go func() { done <- a.RegisterEntityIndexes("users", waitDefs) }()
	return fake, done
}

// blockUntilWaiting returns once the registration waits on fake.
func blockUntilWaiting(t *testing.T, fake *clocktest.Fake) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := fake.BlockUntil(ctx, 1); err != nil {
		t.Fatalf("registration does not wait on the clock: %v", err)
	}
}

// A registration made before the cluster features are enabled waits for them
// and then creates every index.
func TestKVStoreAdapter_RegisterEntityIndexes_WaitsForTheFeatures(t *testing.T) {
	idx := &gatedIndexServicer{}
	fake, done := startRegistration(idx)

	blockUntilWaiting(t, fake)
	fake.Advance(indexFeatureRetry)
	blockUntilWaiting(t, fake)
	if got := idx.attempts.Load(); got != 2 {
		t.Fatalf("creates sent after one retry pause = %d, want 2", got)
	}

	idx.enabled.Store(true)
	fake.Advance(indexFeatureRetry)
	if err := <-done; err != nil {
		t.Fatalf("RegisterEntityIndexes = %v, want nil once the features are enabled", err)
	}
	if len(idx.created) != len(waitDefs) {
		t.Fatalf("created %+v, want %d indexes", idx.created, len(waitDefs))
	}
}

// The wait is bounded: past it the call returns the refusal, which stays
// retryable, and a later call creates the indexes.
func TestKVStoreAdapter_RegisterEntityIndexes_WaitIsBounded(t *testing.T) {
	idx := &gatedIndexServicer{}
	fake, done := startRegistration(idx)

	blockUntilWaiting(t, fake)
	fake.Advance(indexFeatureWait)
	err := <-done

	var inactive *feature.NotActiveError
	if !errors.As(err, &inactive) || inactive.Feature != featuregate.IndexCatalog {
		t.Fatalf("RegisterEntityIndexes = %v, want *feature.NotActiveError for %s", err, featuregate.IndexCatalog)
	}
	var registration *kvstore.IndexRegistrationError
	if !errors.As(err, &registration) {
		t.Fatalf("RegisterEntityIndexes = %v, want *kvstore.IndexRegistrationError", err)
	}
	var permanent *tenant.HomeIndexRefusedError
	if errors.As(err, &permanent) {
		t.Fatalf("RegisterEntityIndexes = %v, marked permanent; want it retryable", err)
	}
	if len(idx.created) != 0 {
		t.Fatalf("created %+v, want none", idx.created)
	}

	idx.enabled.Store(true)
	a := &kvStoreAdapter{idx: idx}
	if err := a.RegisterEntityIndexes("users", waitDefs); err != nil {
		t.Fatalf("second RegisterEntityIndexes: %v", err)
	}
	if len(idx.created) != len(waitDefs) {
		t.Fatalf("created %+v, want %d indexes", idx.created, len(waitDefs))
	}
}

// Any other answer ends the call at once: no feature will change it.
func TestKVStoreAdapter_RegisterEntityIndexes_OtherErrorsDoNotWait(t *testing.T) {
	want := errors.New("no leader")
	idx := &mockIndexServicer{createErr: want}
	fake := clocktest.New()
	a := &kvStoreAdapter{idx: idx, clk: fake}
	if err := a.RegisterEntityIndexes("users", waitDefs); !errors.Is(err, want) {
		t.Fatalf("RegisterEntityIndexes = %v, want %v", err, want)
	}
	if len(idx.created) != 1 || fake.Waiters() != 0 {
		t.Fatalf("sent %d creates with %d waits, want one create and no wait", len(idx.created), fake.Waiters())
	}
}
