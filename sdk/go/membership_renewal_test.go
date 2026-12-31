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

package sdk_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// memberLeases is the lease service and the lease-attached write behind one
// member record. A lease lasts its TTL from the start of the call that granted
// or renewed it. Every call is refused as a leader handing its leadership over
// refuses it, or answered after latency.
type memberLeases struct {
	lease.LeaseServicer

	mu        sync.Mutex
	latency   time.Duration
	refuse    func() bool // nil refuses nothing
	hang      bool        // KeepAlive answers only when its context ends
	ttl       time.Duration
	deadlines map[int64]time.Time
	grants    int64
	attached  int64 // the lease the record was last written with
	lapsed    bool  // the record was found expired
}

// call runs apply after the latency unless the leader refuses the call.
func (m *memberLeases) call(ctx context.Context, apply func(began time.Time) error) error {
	m.mu.Lock()
	refused, latency := m.refuse != nil && m.refuse(), m.latency
	m.mu.Unlock()
	if refused {
		return &service.ProposeError{Err: quicraft.ErrTransferInProgress}
	}
	began := time.Now()
	select {
	case <-time.After(latency):
	case <-ctx.Done():
		return ctx.Err()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observeLocked()
	return apply(began)
}

// observeLocked notes whether the record's lease has run out.
func (m *memberLeases) observeLocked() {
	if m.attached != 0 && !time.Now().Before(m.deadlines[m.attached]) {
		m.lapsed = true
	}
}

func (m *memberLeases) Grant(ctx context.Context, ttl int64) (*lease.Lease, error) {
	var granted *lease.Lease
	err := m.call(ctx, func(began time.Time) error {
		m.grants++
		m.ttl = time.Duration(ttl) * time.Second
		m.deadlines[m.grants] = began.Add(m.ttl)
		granted = &lease.Lease{ID: m.grants}
		return nil
	})
	return granted, err
}

func (m *memberLeases) KeepAlive(ctx context.Context, id int64) (*lease.Lease, error) {
	m.mu.Lock()
	hang := m.hang
	m.mu.Unlock()
	if hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	err := m.call(ctx, func(began time.Time) error {
		if !time.Now().Before(m.deadlines[id]) {
			return &service.LeaseNotFoundError{LeaseID: id}
		}
		m.deadlines[id] = began.Add(m.ttl)
		return nil
	})
	return &lease.Lease{ID: id}, err
}

func (m *memberLeases) Revoke(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.deadlines, id)
	return nil
}

// set changes the model between calls.
func (m *memberLeases) set(change func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	change()
}

// state returns how many leases were granted, the lease the record is attached
// to, and whether the record has lapsed at any time up to now.
func (m *memberLeases) state() (grants, attached int64, lapsed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observeLocked()
	return m.grants, m.attached, m.lapsed
}

// memberWrites is the MVCC surface over memberLeases.
type memberWrites struct {
	service.MVCCKVServicer
	leases *memberLeases
}

func (w *memberWrites) PutWithLease(ctx context.Context, key string, value []byte, id int64) (*service.KeyValue, error) {
	err := w.leases.call(ctx, func(time.Time) error {
		w.leases.attached = id
		return nil
	})
	return &service.KeyValue{Key: []byte(key), Value: value}, err
}

// startMemberRecord registers a member through the client's own membership
// store and advertiser, at their default TTL and interval, and returns the
// leases behind the record.
func startMemberRecord(t *testing.T) (*memberLeases, *cluster.Advertiser) {
	t.Helper()
	leases := &memberLeases{deadlines: map[int64]time.Time{}}
	tr, err := embedded.New(newMockKVService(), &mockAdminService{},
		embedded.WithLeaseService(leases), embedded.WithMVCCService(&memberWrites{leases: leases}))
	if err != nil {
		t.Fatalf("New transport: %v", err)
	}
	client, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	a, err := client.NewNodeAdvertiser(cluster.Member{NodeID: 13, Address: "10.0.0.2:63001"}, cluster.AdvertiseConfig{})
	if err != nil {
		t.Fatalf("NewNodeAdvertiser: %v", err)
	}
	if err := a.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return leases, a
}

// A leader whose leadership is asked away again and again takes one call of
// the member between two transfers. That is enough to renew the lease the
// record has, but not to grant another and write the record again, so a
// refused renewal must leave the lease in place (go-qrdb#3800).
func TestMembershipStore_RefusedRenewalKeepsTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const period, open = 5 * time.Second, time.Second
		leases, a := startMemberRecord(t)
		began := time.Now()
		leases.set(func() {
			leases.latency = open
			leases.refuse = func() bool { return time.Since(began)%period >= open }
		})
		time.Sleep(2 * time.Minute)
		synctest.Wait()

		grants, _, lapsed := leases.state()
		if lapsed {
			t.Error("the record lapsed while its node was running")
		}
		if grants != 1 {
			t.Errorf("leases granted = %d, want the first one renewed", grants)
		}
		leases.set(func() { leases.refuse = nil })
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// A renewal that ran out of time says nothing about the lease, so the next one
// renews the same lease.
func TestMembershipStore_UnansweredRenewalKeepsTheLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leases, a := startMemberRecord(t)
		leases.set(func() { leases.hang = true })
		time.Sleep(2*cluster.DefaultKeepAliveInterval + time.Millisecond)
		leases.set(func() { leases.hang = false })
		time.Sleep(time.Minute)
		synctest.Wait()

		if grants, _, lapsed := leases.state(); grants != 1 || lapsed {
			t.Errorf("leases granted = %d, record lapsed = %v, want the first lease renewed in time", grants, lapsed)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// A lease that is gone is replaced, and the record written again under the new
// one: a store that kept it would renew a lease that no longer exists forever.
func TestMembershipStore_LostLeaseIsGrantedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leases, a := startMemberRecord(t)
		if err := leases.Revoke(context.Background(), 1); err != nil {
			t.Fatalf("Revoke: %v", err)
		}
		time.Sleep(2 * cluster.DefaultKeepAliveInterval)
		synctest.Wait()

		if grants, attached, _ := leases.state(); grants != 2 || attached != 2 {
			t.Errorf("leases granted = %d, record attached to lease %d, want the record under a second lease", grants, attached)
		}
		if err := a.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}
