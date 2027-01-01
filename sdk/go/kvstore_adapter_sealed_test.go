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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusingKV is a transport client whose every call is refused with err.
type refusingKV struct {
	*mockTransportKV
	err error
}

func newRefusingKV(err error) *refusingKV {
	return &refusingKV{err: err, mockTransportKV: &mockTransportKV{
		putFn:    func(context.Context, string, []byte, ...transport.WriteOption) error { return err },
		getFn:    func(context.Context, string, ...transport.ReadOption) ([]byte, error) { return nil, err },
		deleteFn: func(context.Context, string, ...transport.WriteOption) error { return err },
		listFn:   func(context.Context, string, ...transport.ReadOption) ([]string, error) { return nil, err },
		scanFn:   func(context.Context, string, ...transport.ReadOption) (map[string][]byte, error) { return nil, err },
		existsFn: func(context.Context, string, ...transport.ReadOption) (bool, error) { return false, err },
	}}
}

func (r *refusingKV) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, r.err
}

func (r *refusingKV) CompareAndDelete(context.Context, string, []byte) (bool, error) {
	return false, r.err
}

func (r *refusingKV) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	return false, r.err
}

func (r *refusingKV) ExecuteTransaction(context.Context, *transport.TransactionRequest, ...transport.WriteOption) (*transport.TransactionResponse, error) {
	return nil, r.err
}

func newRefusingIndex(err error) *mockTransportIndex {
	return &mockTransportIndex{
		createFn: func(context.Context, string, string, transport.IndexConfig) error { return err },
		dropFn:   func(context.Context, string) error { return err },
		queryFn:  func(context.Context, string, string) (*transport.IndexQueryResponse, error) { return nil, err },
		scanFn: func(context.Context, string, *string, *string) (*transport.IndexScanResponse, error) {
			return nil, err
		},
		listFn: func(context.Context) (*transport.IndexListResponse, error) { return nil, err },
	}
}

// guardedStore is a store with every kind of guarded write.
type guardedStore interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// storeCalls is every call of the store that reaches the server.
func storeCalls(a guardedStore) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"Put":    func(ctx context.Context) error { return a.Put(ctx, "k", []byte("v")) },
		"Get":    func(ctx context.Context) error { _, err := a.Get(ctx, "k"); return err },
		"Delete": func(ctx context.Context) error { return a.Delete(ctx, "k") },
		"Exists": func(ctx context.Context) error { _, err := a.Exists(ctx, "k"); return err },
		"List":   func(ctx context.Context) error { _, err := a.List(ctx, "k"); return err },
		"Scan": func(ctx context.Context) error {
			return a.Scan(ctx, "k", func(string, []byte) error { return nil })
		},
		"PutIfAbsent":      func(ctx context.Context) error { _, err := a.PutIfAbsent(ctx, "k", nil); return err },
		"CompareAndDelete": func(ctx context.Context) error { _, err := a.CompareAndDelete(ctx, "k", nil); return err },
		"CompareAndSwap":   func(ctx context.Context) error { _, err := a.CompareAndSwap(ctx, "k", nil, nil); return err },
		"PutAllIfUnchanged": func(ctx context.Context) error {
			_, err := a.PutAllIfUnchanged(ctx, "g", nil, []kvstore.KV{{Key: "k"}})
			return err
		},
		"PutAllIfAllUnchanged": func(ctx context.Context) error {
			_, err := a.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: "g"}}, []kvstore.KV{{Key: "k"}})
			return err
		},
		"RegisterEntityIndexes": func(context.Context) error {
			return a.RegisterEntityIndexes("user", []kvstore.EntityIndex{{JSONFieldName: "email"}})
		},
		"QueryIndex": func(ctx context.Context) error { _, err := a.QueryIndex(ctx, "email", []byte("a")); return err },
		"ScanIndex":  func(ctx context.Context) error { _, err := a.ScanIndex(ctx, "email", nil, nil); return err },
	}
}

// Every call of the store of a sealed tenant matches ErrTenantStoreSealed, as
// the embedded store's does, and keeps the transport's error. An unavailable
// answer that does not name the tenant as sealed, a draining node's, does not
// match it.
func TestKVStoreAdapter_SealedTenantMatchesErrTenantStoreSealed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason string
		sealed bool
	}{
		{"tenant sealed", replicaforward.ReasonTenantSealed, true},
		{"unavailable without a reason", "", false},
		{"unavailable for another reason", replicaforward.ReasonLeaderTransferTimeout, false},
	} {
		refusal := &transport.RequestError{
			Method: "GET /v1/kv/k", StatusCode: 503, Reason: tc.reason, Err: errors.New("store unavailable"),
		}
		adapter := &kvStoreAdapter{kv: newRefusingKV(refusal), index: newRefusingIndex(refusal)}
		for call, do := range storeCalls(adapter) {
			t.Run(tc.name+"/"+call, func(t *testing.T) {
				err := do(context.Background())
				if got := errors.Is(err, ErrTenantStoreSealed); got != tc.sealed {
					t.Fatalf("errors.Is(%v, ErrTenantStoreSealed) = %v, want %v", err, got, tc.sealed)
				}
				var kept *transport.RequestError
				if !errors.As(err, &kept) || kept != refusal {
					t.Fatalf("err = %#v, want it to hold the transport's error", err)
				}
				if tc.sealed && err.Error() == ErrTenantStoreSealed.Error() {
					t.Fatalf("err text = %q, want the transport's", err)
				}
			})
		}
	}
}
