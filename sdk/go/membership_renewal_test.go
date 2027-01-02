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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	quicapi "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	restapi "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	unixapi "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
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
	noDB      bool        // KeepAlive does not find the database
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
	hang, noDB := m.hang, m.noDB
	m.mu.Unlock()
	if noDB {
		return nil, &service.DatabaseNotFoundError{}
	}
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

// remoteLeaseTLS returns the TLS configurations of a server on the loopback
// address and of a client that trusts it.
func remoteLeaseTLS(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	hs := httptest.NewTLSServer(nil)
	t.Cleanup(hs.Close)
	roots := x509.NewCertPool()
	roots.AddCert(hs.Certificate())
	protocols := []string{quicwire.ProtocolV3}
	server = &tls.Config{Certificates: hs.TLS.Certificates, MinVersion: tls.VersionTLS13, NextProtos: protocols}
	client = &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13, NextProtos: protocols}
	return server, client
}

// startServer runs a server until the test ends.
func startServer(t *testing.T, srv interface {
	Start() error
	Stop()
}) {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
}

// remoteLeaseTransports is every network transport that serves leases. Each
// entry starts the transport's own server over the given services and returns
// the client transport for it.
var remoteLeaseTransports = []struct {
	name string
	dial func(t *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error)
}{
	{"rest", func(t *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error) {
		srv := restapi.NewServer(newMockKVService(), &mockAdminService{}, "127.0.0.1:0",
			restapi.WithLease(leases), restapi.WithMVCC(writes))
		hs := httptest.NewServer(srv.Handler())
		t.Cleanup(hs.Close)
		return rest.New(transport.WithAddress(hs.URL))
	}},
	{"grpc", func(t *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error) {
		serverTLS, clientTLS := remoteLeaseTLS(t)
		srv := grpcapi.NewServer(newMockKVService(), &mockAdminService{}, "127.0.0.1:0",
			grpcapi.WithTLS(serverTLS), grpcapi.WithLease(leases), grpcapi.WithMVCC(writes))
		startServer(t, srv)
		return grpctransport.New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientTLS))
	}},
	{"quic", func(t *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error) {
		serverTLS, clientTLS := remoteLeaseTLS(t)
		srv := quicapi.NewServer(newMockKVService(), &mockAdminService{}, "127.0.0.1:0",
			quicapi.WithTLS(serverTLS), quicapi.WithLease(leases), quicapi.WithMVCC(writes))
		startServer(t, srv)
		return quictransport.New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientTLS))
	}},
	{"unix", func(t *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error) {
		// Not t.TempDir: its path can exceed the socket path limit.
		dir, err := os.MkdirTemp("", "qrdb")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		path := filepath.Join(dir, "s")
		serverTLS, clientTLS := remoteLeaseTLS(t)
		startServer(t, unixapi.NewServer(newMockKVService(), &mockAdminService{}, path,
			unixapi.WithTLS(serverTLS), unixapi.WithLease(leases), unixapi.WithMVCC(writes)))
		return unixtransport.New(transport.WithAddress(path), transport.WithTLSConfig(clientTLS))
	}},
	{"mcp", func(_ *testing.T, leases *memberLeases, writes *memberWrites) (transport.Transport, error) {
		srv := mcpapi.NewServer(newMockKVService(), &mockAdminService{}, ":0",
			mcpapi.WithLease(leases), mcpapi.WithMVCC(writes))
		return mcptransport.NewInProcess(srv.MCPServer())
	}},
}

// A remote client sees a refusal as its transport's own error, which does not
// name the leadership change behind it. Its member record keeps its lease all
// the same, and gets another one only when the server says the lease is gone.
func TestMembershipStore_RemoteRenewal(t *testing.T) {
	for _, tc := range remoteLeaseTransports {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			leases := &memberLeases{deadlines: map[int64]time.Time{}}
			tr, err := tc.dial(t, leases, &memberWrites{leases: leases})
			if err != nil {
				t.Fatalf("New transport: %v", err)
			}
			client, err := sdk.NewClient(tr)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			if err := client.Connect(ctx); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() { _ = client.Close() })
			store := client.NewMembershipStore()
			put := func() error { return store.PutMember(ctx, 13, []byte("{}"), time.Hour) }
			if err := put(); err != nil {
				t.Fatalf("registration: %v", err)
			}

			leases.set(func() { leases.refuse = func() bool { return true } })
			err = put()
			var refused *transport.RequestError
			if !errors.As(err, &refused) {
				t.Fatalf("refused renewal = %T %v, want the transport's request error", err, err)
			}
			leases.set(func() { leases.refuse = nil })
			if err := put(); err != nil {
				t.Fatalf("renewal after the refusal: %v", err)
			}
			if grants, attached, _ := leases.state(); grants != 1 || attached != 1 {
				t.Fatalf("after a refused renewal: leases granted = %d, record attached to lease %d, want the first lease renewed", grants, attached)
			}

			// A node that cannot resolve the client's database answers a
			// not-found too, and says nothing about the lease.
			leases.set(func() { leases.noDB = true })
			if err := put(); err == nil {
				t.Fatal("a renewal on a node without the database succeeded")
			}
			leases.set(func() { leases.noDB = false })
			if err := put(); err != nil {
				t.Fatalf("renewal after the missing database: %v", err)
			}
			if grants, attached, _ := leases.state(); grants != 1 || attached != 1 {
				t.Fatalf("after a missing database: leases granted = %d, record attached to lease %d, want the first lease renewed", grants, attached)
			}

			if err := leases.Revoke(ctx, 1); err != nil {
				t.Fatalf("Revoke: %v", err)
			}
			if err := put(); err == nil {
				t.Fatal("the renewal of a lost lease succeeded")
			}
			if err := put(); err != nil {
				t.Fatalf("registration after the loss: %v", err)
			}
			if grants, attached, _ := leases.state(); grants != 2 || attached != 2 {
				t.Errorf("after a lost lease: leases granted = %d, record attached to lease %d, want the record under a second lease", grants, attached)
			}
		})
	}
}
