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

package tenant

import (
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// memHomeOpener is the HomeOpener of this package's tests: each barrier a
// tenant is opened over gets a home of its own in memory, as the standalone
// engine opens a home over the barrier it is handed. The engine itself is
// in pkg/server/lifecycle (which imports this package), and its tests run
// the same contract over the files it writes.
type memHomeOpener struct {
	mu    sync.Mutex
	homes map[*seal.TenantBarrier]*kvstoretest.GuardedMemoryStore
	opens int
}

func newMemHomeOpener() *memHomeOpener {
	return &memHomeOpener{homes: map[*seal.TenantBarrier]*kvstoretest.GuardedMemoryStore{}}
}

// OpenHome implements HomeOpener. A sealed barrier opens nothing.
func (o *memHomeOpener) OpenHome(_ context.Context, tb *seal.TenantBarrier) (HomeKVStore, func(), error) {
	if tb.IsSealed() {
		return nil, nil, seal.ErrSealed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.opens++
	h, ok := o.homes[tb]
	if !ok {
		h = kvstoretest.NewGuardedMemoryStore()
		o.homes[tb] = h
	}
	return h, func() {}, nil
}

// home returns the home opened over tb, or nil when none was.
func (o *memHomeOpener) home(tb *seal.TenantBarrier) *kvstoretest.GuardedMemoryStore {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.homes[tb]
}

// testHomeOpeners maps each test registry to the opener its LocalHomes
// use, so a test reaches a tenant's home without threading the opener.
var testHomeOpeners = struct {
	sync.Mutex
	by map[*seal.BarrierRegistry]*memHomeOpener
}{by: map[*seal.BarrierRegistry]*memHomeOpener{}}

// newTestLocalHomes returns LocalHomes over reg and the registry's test
// opener (one per registry).
func newTestLocalHomes(t *testing.T, reg *seal.BarrierRegistry, opts ...LocalHomesOption) *LocalHomes {
	t.Helper()
	homes, err := NewLocalHomes(reg, homeOpenerOf(reg), opts...)
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	return homes
}

// homeOpenerOf returns reg's test opener, creating it on first use.
func homeOpenerOf(reg *seal.BarrierRegistry) *memHomeOpener {
	testHomeOpeners.Lock()
	defer testHomeOpeners.Unlock()
	o, ok := testHomeOpeners.by[reg]
	if !ok {
		o = newMemHomeOpener()
		testHomeOpeners.by[reg] = o
	}
	return o
}

// tenantHome returns the home of tenantID's current barrier in f, failing
// the test when none was opened.
func tenantHome(t *testing.T, f *homeFixture, tenantID string) *kvstoretest.GuardedMemoryStore {
	t.Helper()
	tb, err := f.reg.GetTenant(tenantID)
	if err != nil {
		t.Fatalf("GetTenant(%s): %v", tenantID, err)
	}
	h := homeOpenerOf(f.reg).home(tb)
	if h == nil {
		t.Fatalf("no home opened for %s", tenantID)
	}
	return h
}
