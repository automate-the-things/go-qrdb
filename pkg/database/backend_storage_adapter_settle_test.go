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

package database

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync/atomic"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objfactory "github.com/jeremyhahn/go-objstore/pkg/factory"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// errApplyOutage is the provider failure applyOutageStore injects.
var errApplyOutage = errors.New("object provider unavailable")

// applyOutageSeq names each test's provider registration uniquely: a
// registration is process-wide and is never replaced.
var applyOutageSeq atomic.Uint64

// applyOutageStore is the object provider under the production objstore
// engine. Armed with n, it lets the next n object Puts through and fails every
// one after them, as a provider outage starting mid-commit would.
type applyOutageStore struct {
	objcommon.Storage
	armed   atomic.Bool
	allowed atomic.Int64
}

func (s *applyOutageStore) arm(n int64) {
	s.allowed.Store(n)
	s.armed.Store(true)
}

func (s *applyOutageStore) Put(name string, data io.Reader) error {
	if s.armed.Load() && s.allowed.Add(-1) < 0 {
		return errApplyOutage
	}
	return s.Storage.Put(name, data)
}

// openApplyOutageBackend opens a StandaloneBackend on the objstore engine over
// a memory provider wrapped in applyOutageStore, registered under a name of
// its own, as a deployment's provider is reached through objstore.New.
func openApplyOutageBackend(t *testing.T) (*StandaloneBackend, *applyOutageStore) {
	t.Helper()
	var store *applyOutageStore
	name := "qrdb-database-apply-outage-" + strconv.FormatUint(applyOutageSeq.Add(1), 10)
	err := objstore.RegisterProvider(name, objstore.ProviderCredentials{},
		func(_ map[string]string, _ objcommon.Credentials) (objcommon.Storage, error) {
			inner, err := objfactory.NewStorage("memory", map[string]string{}, objcommon.Credentials{})
			if err != nil {
				return nil, err
			}
			store = &applyOutageStore{Storage: inner}
			return store, nil
		})
	if err != nil {
		t.Fatalf("register provider %s: %v", name, err)
	}
	engine, err := objstore.New(name, map[string]string{})
	if err != nil {
		t.Fatalf("objstore.New(%s): %v", name, err)
	}
	backend := NewStandaloneBackend(engine)
	t.Cleanup(func() { _ = backend.Close() })
	return backend, store
}

// TestBackendStorageAdapter_ConditionalWriteAfterFailedBatchSettlesFirst pins
// that the adapter's conditional verbs over a standalone objstore backend
// judge the key against the state a failed guarded batch's commit lands on.
// The batch publishes its journal and the provider fails before the batch is
// applied, so the commit is pending: a read still sees the pre-batch value,
// and the next write replays the batch first. A verb that compared with Get
// and wrote with Put decided against the pre-batch value and then wrote over
// the replayed batch, reporting success against a stale expectation.
func TestBackendStorageAdapter_ConditionalWriteAfterFailedBatchSettlesFirst(t *testing.T) {
	ctx := context.Background()
	cases := map[string]struct {
		verb    func(a *BackendStorageAdapter) (bool, error)
		key     string
		settled string
	}{
		"compare and swap against the pre-batch value": {
			verb: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndSwap(ctx, "k", []byte("old"), []byte("swapped"))
			},
			key:     "k",
			settled: "batch",
		},
		"compare and delete against the pre-batch value": {
			verb: func(a *BackendStorageAdapter) (bool, error) {
				return a.CompareAndDelete(ctx, "k", []byte("old"))
			},
			key:     "k",
			settled: "batch",
		},
		"put if absent on a key the batch creates": {
			verb: func(a *BackendStorageAdapter) (bool, error) {
				return a.PutIfAbsent(ctx, "n", []byte("put"))
			},
			key:     "n",
			settled: "created",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			backend, store := openApplyOutageBackend(t)
			adapter := NewBackendStorageAdapter(backend)
			if err := adapter.Put(ctx, "k", []byte("old")); err != nil {
				t.Fatalf("Put k: %v", err)
			}

			// The journal publish is the commit's first object Put; the
			// provider fails from the apply on.
			store.arm(1)
			applied, err := adapter.PutAllIfAllUnchanged(ctx,
				[]kvstore.Guard{{Key: "k", Value: []byte("old")}},
				[]kvstore.KV{{Key: "k", Value: []byte("batch")}, {Key: "n", Value: []byte("created")}})
			if !errors.Is(err, errApplyOutage) || applied {
				t.Fatalf("PutAllIfAllUnchanged = %v, %v; want false, the provider outage", applied, err)
			}
			store.armed.Store(false)
			if got := mustAdapterGet(t, adapter, "k"); got != "old" {
				t.Fatalf("k = %q after the failed apply, want the pre-batch value (the commit pending)", got)
			}

			ok, err := tc.verb(adapter)
			if err != nil || ok {
				t.Fatalf("verb = %v, %v; want false, nil: the pending batch decides the key", ok, err)
			}
			if got := mustAdapterGet(t, adapter, tc.key); got != tc.settled {
				t.Fatalf("%s = %q, want %q, the settled batch", tc.key, got, tc.settled)
			}
		})
	}
}

func mustAdapterGet(t *testing.T, a *BackendStorageAdapter, key string) string {
	t.Helper()
	v, err := a.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	return string(v)
}
