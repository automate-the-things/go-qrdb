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

package server

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// errTestHomeHeld is returned by testLocalHomes.OpenHome while a home is
// held closed.
var errTestHomeHeld = errors.New("test home held closed")

// testLocalHomes is the home opener and holder of this package's tests: one
// home per tenant in memory, kept across the barrier it is opened over as
// the standalone engine's files are, refused while sealed or held. The
// engine itself is in pkg/server/lifecycle (which imports this package); its
// tests migrate a home's files.
type testLocalHomes struct {
	mu    sync.Mutex
	homes map[string]*kvstoretest.GuardedMemoryStore
	held  map[string]int
	holds int
	// storeDir is the store directory HoldHome reports for every tenant
	// ("" for none); holdErr, when set, is HoldHome's refusal.
	storeDir string
	holdErr  error
}

func newTestLocalHomes() *testLocalHomes {
	return &testLocalHomes{homes: map[string]*kvstoretest.GuardedMemoryStore{}, held: map[string]int{}}
}

// OpenHome implements tenant.HomeOpener.
func (o *testLocalHomes) OpenHome(_ context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, func(), error) {
	if tb.IsSealed() {
		return nil, nil, seal.ErrSealed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	id := tb.TenantID()
	if o.held[id] > 0 {
		return nil, nil, errTestHomeHeld
	}
	h, ok := o.homes[id]
	if !ok {
		h = kvstoretest.NewGuardedMemoryStore()
		o.homes[id] = h
	}
	return h, func() {}, nil
}

// HoldHome implements LocalHomeHolder.
func (o *testLocalHomes) HoldHome(tenantID string) (string, func(), error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.holdErr != nil {
		return "", nil, o.holdErr
	}
	o.held[tenantID]++
	o.holds++
	var once sync.Once
	return o.storeDir, func() {
		once.Do(func() {
			o.mu.Lock()
			defer o.mu.Unlock()
			o.held[tenantID]--
		})
	}, nil
}

// isHeld reports whether tenantID's home is held closed now.
func (o *testLocalHomes) isHeld(tenantID string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.held[tenantID] > 0
}

// testLocalHomesByReg maps each test registry to its opener, so a test
// reaches the homes without threading the opener.
var testLocalHomesByReg = struct {
	sync.Mutex
	by map[*seal.BarrierRegistry]*testLocalHomes
}{by: map[*seal.BarrierRegistry]*testLocalHomes{}}

// localHomesOf returns reg's test opener, creating it on first use.
func localHomesOf(reg *seal.BarrierRegistry) *testLocalHomes {
	testLocalHomesByReg.Lock()
	defer testLocalHomesByReg.Unlock()
	o, ok := testLocalHomesByReg.by[reg]
	if !ok {
		o = newTestLocalHomes()
		testLocalHomesByReg.by[reg] = o
	}
	return o
}

// newWiredLocalHomes returns tenant.LocalHomes over reg's test opener, gated
// by hostReg (when non-nil) and with hostReg holding homes through it,
// exactly as AttachLocalTenantHomes wires a standalone node.
func newWiredLocalHomes(reg *seal.BarrierRegistry, hostReg *TenantHostRegistry) (*tenant.LocalHomes, error) {
	opener := localHomesOf(reg)
	var opts []tenant.LocalHomesOption
	if hostReg != nil {
		opts = append(opts, tenant.WithHomeAdmission(hostReg))
		hostReg.SetLocalHomeHolder(opener)
	}
	return tenant.NewLocalHomes(reg, opener, opts...)
}

// holdCount is how many times a home was held.
func (o *testLocalHomes) holdCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.holds
}

// TestTenantHostRegistryHolder_SetLocalHomeHolder proves that a home holder
// set on the late-bound registry holder reaches the registry whichever is
// first, so a migration on a node that attaches its homes before the
// registry is built (the SDK's standalone boot) closes the tenant's home.
func TestTenantHostRegistryHolder_SetLocalHomeHolder(t *testing.T) {
	for _, homesFirst := range []bool{true, false} {
		name := "registry first"
		if homesFirst {
			name = "homes first"
		}
		t.Run(name, func(t *testing.T) {
			homes := newTestLocalHomes()
			reg := &TenantHostRegistry{}
			var holder TenantHostRegistryHolder
			if homesFirst {
				holder.SetLocalHomeHolder(homes)
				holder.Store(reg)
			} else {
				holder.Store(reg)
				holder.SetLocalHomeHolder(homes)
			}
			_, release, err := reg.holdLocalHome("acme")
			if err != nil {
				t.Fatalf("holdLocalHome: %v", err)
			}
			if !homes.isHeld("acme") {
				t.Fatal("the registry did not hold the home through the holder's LocalHomeHolder")
			}
			release()
			if homes.isHeld("acme") {
				t.Fatal("release did not let the home go")
			}
			if got := homes.holdCount(); got != 1 {
				t.Fatalf("holds = %d, want 1", got)
			}
		})
	}
}
