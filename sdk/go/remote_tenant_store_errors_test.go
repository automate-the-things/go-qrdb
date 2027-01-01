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

package sdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// storeOver returns the store of tenant acme over a connection that answers with
// kv and index, and the mark of that connection.
func storeOver(kv transport.KVClient, index transport.IndexClient) (*remoteTenantStore, *atomic.Bool) {
	r := &RemoteTenantStoreResolver{ctx: context.Background(), tenants: make(map[string]*remoteTenant)}
	conn := &remoteTenantConn{adapter: &kvStoreAdapter{kv: kv, index: index}}
	conn.store = &remoteTenantStore{tenantID: "acme", resolver: r}
	r.tenants["acme"] = &remoteTenant{id: "acme", conn: conn}
	return conn.store, &conn.suspect
}

// TestRemoteTenantStore_EveryCallAnswersAsAResolversStore refuses each call of
// the store with each kind of failure.
func TestRemoteTenantStore_EveryCallAnswersAsAResolversStore(t *testing.T) {
	requestFailed := func(err error) error { return &transport.RequestError{Method: "call", Err: err} }
	for _, tc := range []struct {
		name string
		err  error
		// sealed and unreachable say what the answer matches, suspect whether
		// the next Resolve asks the connection.
		sealed, unreachable, suspect bool
	}{
		{"tenant sealed", &transport.RequestError{Method: "call", Reason: replicaforward.ReasonTenantSealed}, true, false, false},
		{"node sealed", requestFailed(&transport.BarrierSealedError{}), true, true, true},
		{"no connection", &transport.ConnectionError{Err: errors.New("refused")}, true, true, true},
		{"dial failed", requestFailed(&net.OpError{Op: "dial", Err: errors.New("refused")}), true, true, true},
		{"connection ended before the call", fmt.Errorf("open stream: %w", net.ErrClosed), true, true, true},
		{"deadline before the call", context.DeadlineExceeded, true, true, true},
		{"deadline of a sent call", requestFailed(context.DeadlineExceeded), false, false, true},
		{"connection ended in the call", requestFailed(&net.OpError{Op: "read", Err: net.ErrClosed}), false, false, true},
		{"answer cut off", requestFailed(io.ErrUnexpectedEOF), false, false, true},
		{"unavailable without a reason", &transport.RequestError{Method: "call", StatusCode: 503}, false, false, true},
		{"caller gave up", requestFailed(context.Canceled), false, false, false},
		{"caller gave up before the call", &transport.ConnectionError{Err: context.Canceled}, false, false, false},
	} {
		store, suspect := storeOver(newRefusingKV(tc.err), newRefusingIndex(tc.err))
		for call, do := range storeCalls(store) {
			t.Run(tc.name+"/"+call, func(t *testing.T) {
				suspect.Store(false)
				err := do(t.Context())
				if !errors.Is(err, tc.err) {
					t.Fatalf("err = %T %v, want it to hold the transport's error", err, err)
				}
				if got := errors.Is(err, ErrTenantStoreSealed); got != tc.sealed {
					t.Errorf("errors.Is(%v, ErrTenantStoreSealed) = %v, want %v", err, got, tc.sealed)
				}
				unreachable, ok := errors.AsType[*TenantStoreUnreachableError](err)
				if ok != tc.unreachable || ok && unreachable.TenantID != "acme" {
					t.Errorf("err = %T %v, unreachable = %v, want %v and tenant acme", err, err, ok, tc.unreachable)
				}
				if got := suspect.Load(); got != tc.suspect {
					t.Errorf("suspect = %v, want %v", got, tc.suspect)
				}
			})
		}
	}
}

// An error of a scan's own callback is the caller's and says nothing about the
// tenant, whatever it looks like.
func TestRemoteTenantStore_ScanReturnsTheCallbacksError(t *testing.T) {
	kv := &mockTransportKV{scanFn: func(context.Context, string, ...transport.ReadOption) (map[string][]byte, error) {
		return map[string][]byte{"k": nil}, nil
	}}
	store, suspect := storeOver(kv, newRefusingIndex(nil))
	stop := &net.OpError{Op: "dial", Err: errors.New("the callback's own")}
	err := store.Scan(t.Context(), "", func(string, []byte) error { return stop })
	if !errors.Is(err, stop) || errors.Is(err, ErrTenantStoreSealed) || suspect.Load() {
		t.Errorf("err = %v, suspect = %v, want the callback's error alone", err, suspect.Load())
	}
}

// No transport has compound indexes, which says nothing about the connection.
func TestRemoteTenantStore_MissingCapabilityKeepsTheConnection(t *testing.T) {
	store, suspect := storeOver(newRefusingKV(nil), newRefusingIndex(nil))
	_, queryErr := store.QueryCompoundIndex(t.Context(), "email", [][]byte{[]byte("a"), []byte("b")})
	_, scanErr := store.ScanCompoundIndex(t.Context(), "email", [][]byte{[]byte("a")}, nil, nil)
	for _, err := range []error{queryErr, scanErr} {
		if !errors.Is(err, kvstore.ErrIndexUnsupported) || errors.Is(err, ErrTenantStoreSealed) || suspect.Load() {
			t.Errorf("err = %v, suspect = %v, want ErrIndexUnsupported on a connection that is not", err, suspect.Load())
		}
	}
}
