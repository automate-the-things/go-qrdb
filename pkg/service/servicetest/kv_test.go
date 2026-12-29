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

package servicetest_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

// TestKVService_Parameters proves what the constructor and the fields choose:
// who owns a stored value, the order of List, the read hook and the errors.
func TestKVService_Parameters(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		kv   *servicetest.KVService
		want string // the stored value once the caller changes its slice
	}{
		"plain":   {servicetest.NewKVService(), "X"},
		"ordered": {servicetest.NewOrderedKVService(), "v"},
	} {
		value := []byte("v")
		for _, k := range []string{"c", "a", "b"} {
			if err := tc.kv.Put(ctx, k, value); err != nil {
				t.Fatalf("%s: Put: %v", name, err)
			}
		}
		value[0] = 'X'
		if got, err := tc.kv.Get(ctx, "a"); err != nil || string(got) != tc.want {
			t.Errorf("%s: Get = %q, %v, want %q", name, got, err, tc.want)
		}
		keys, err := tc.kv.List(ctx, "")
		if err != nil || len(keys) != 3 || (name == "ordered" && !slices.IsSorted(keys)) {
			t.Errorf("%s: List = %v, %v", name, keys, err)
		}
	}

	kv := servicetest.NewKVService()
	calls := 0
	kv.OnGetWithConsistency = func(consistency.ReadOptions) { calls++ }
	kv.GetErr = errors.New("get failed")
	if _, err := kv.GetWithConsistency(ctx, "a", consistency.ReadOptions{}); !errors.Is(err, kv.GetErr) || calls != 1 {
		t.Errorf("GetWithConsistency = %v after %d hook calls, want %v and one", err, calls, kv.GetErr)
	}
}
