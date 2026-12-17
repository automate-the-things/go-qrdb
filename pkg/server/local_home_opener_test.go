package server

import (
	"context"
	"errors"
	"sync"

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
}

func newTestLocalHomes() *testLocalHomes {
	return &testLocalHomes{homes: map[string]*kvstoretest.GuardedMemoryStore{}, held: map[string]int{}}
}

// OpenHome implements tenant.HomeOpener.
func (o *testLocalHomes) OpenHome(_ context.Context, tb *seal.TenantBarrier) (tenant.HomeKVStore, error) {
	if tb.IsSealed() {
		return nil, seal.ErrSealed
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	id := tb.TenantID()
	if o.held[id] > 0 {
		return nil, errTestHomeHeld
	}
	h, ok := o.homes[id]
	if !ok {
		h = kvstoretest.NewGuardedMemoryStore()
		o.homes[id] = h
	}
	return h, nil
}

// HoldHome implements LocalHomeHolder.
func (o *testLocalHomes) HoldHome(tenantID string) (func(), error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.held[tenantID]++
	o.holds++
	var once sync.Once
	return func() {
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
