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

package kvstore_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// reportingStore reports what it is told to.
type reportingStore struct {
	*kvstoretest.GuardedMemoryStore
	report bool
}

func (s reportingStore) HasGuardedBatch() bool { return s.report }

// silentStore has the guarded batch by type but does not report it.
type silentStore struct {
	kvstore.MultiGuardedBatchKVStore
}

// TestNamespacedKVStore_ReportsTheInnerStore: every namespaced wrapper that
// serves PutAllIfAllUnchanged reports what the store it wraps reports, and a
// store that cannot report counts as having no guarded batch.
func TestNamespacedKVStore_ReportsTheInnerStore(t *testing.T) {
	cases := map[string]struct {
		inner kvstore.KVStore
		want  bool
	}{
		"reports true":  {reportingStore{kvstoretest.NewGuardedMemoryStore(), true}, true},
		"reports false": {reportingStore{kvstoretest.NewGuardedMemoryStore(), false}, false},
		"cannot report": {silentStore{kvstoretest.NewGuardedMemoryStore()}, false},
		"memory double": {kvstoretest.NewGuardedMemoryStore(), true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := kvstore.HasGuardedBatch(tc.inner); got != tc.want {
				t.Fatalf("inner HasGuardedBatch = %v, want %v", got, tc.want)
			}
			ns, err := kvstore.NewNamespacedKVStore(tc.inner, "ns/")
			if err != nil {
				t.Fatalf("NewNamespacedKVStore: %v", err)
			}
			if got := kvstore.HasGuardedBatch(ns); got != tc.want {
				t.Fatalf("namespaced HasGuardedBatch = %v, want %v", got, tc.want)
			}
		})
	}
	if kvstore.HasGuardedBatch(kvstore.NewMemoryKVStore()) {
		t.Fatal("a store without the batch reports one")
	}
}
