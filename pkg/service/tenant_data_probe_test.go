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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// probeMVCC answers Range with a fixed count or error. Only Range is
// implemented; the probe calls nothing else, and the embedded nil interface
// makes any other call fail loudly.
type probeMVCC struct {
	MVCCKVServicer
	count int64
	err   error
}

func (m *probeMVCC) Range(context.Context, []byte, []byte, ...RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	return nil, m.count, 0, m.err
}

// probeResolver resolves the fixed services a probe test wires.
type probeResolver struct {
	kv      KVServicer
	kvErr   error
	mvcc    MVCCKVServicer
	mvccErr error
}

func (r *probeResolver) KVService(string, string) (KVServicer, error)       { return r.kv, r.kvErr }
func (r *probeResolver) MVCCService(string, string) (MVCCKVServicer, error) { return r.mvcc, r.mvccErr }

func TestTenantDataProbe(t *testing.T) {
	withKey := newAFMockKV()
	withKey.store["user-key"] = []byte("v")
	rangeErr := errors.New("range timeout")
	kvErr := errors.New("leader unavailable")

	tests := []struct {
		name    string
		r       *probeResolver
		want    bool
		wantErr error
	}{
		// Relational tables live under reserved prefixes the KV list filters
		// out: the unfiltered MVCC count is what sees them.
		{"mvcc count sees relational-only data", &probeResolver{kv: newAFMockKV(), mvcc: &probeMVCC{count: 3}}, true, nil},
		{"mvcc count of zero is empty", &probeResolver{kv: withKey, mvcc: &probeMVCC{}}, false, nil},
		{"mvcc error fails closed", &probeResolver{kv: newAFMockKV(), mvcc: &probeMVCC{err: rangeErr}}, false, rangeErr},
		{"non-mvcc shard answers from the kv list", &probeResolver{kv: withKey, mvcc: &probeMVCC{err: &MVCCBackendRequiredError{}}}, true, nil},
		{"no mvcc service answers from the kv list", &probeResolver{kv: newAFMockKV()}, false, nil},
		{"mvcc resolve error answers from the kv list", &probeResolver{kv: withKey, mvccErr: errors.New("no mvcc")}, true, nil},
		{"kv resolve error fails closed", &probeResolver{kvErr: kvErr}, false, kvErr},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NewTenantDataProbe(tc.r).TenantHasData(context.Background(), "acme")
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("hasData = %v, want %v", got, tc.want)
			}
		})
	}
}
