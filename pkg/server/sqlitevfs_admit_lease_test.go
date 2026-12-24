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
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// metaAt reads the wiring database's meta record at the backend's current
// revision.
func metaAt(t *testing.T, w *wiringStore) ([]byte, bool) {
	t.Helper()
	metaKey, err := sqlitevfs.MetaKey(wiringDB)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	rev, err := w.backend.Revision(t.Context())
	if err != nil {
		t.Fatalf("Revision: %v", err)
	}
	value, found, err := w.backend.GetAt(t.Context(), metaKey, rev)
	if err != nil {
		t.Fatalf("GetAt meta: %v", err)
	}
	return value, found
}

// grantLease grants a lease in the test database and returns its ID.
func grantLease(t *testing.T, reg service.Registry) int64 {
	t.Helper()
	leases, err := reg.LeaseService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("LeaseService: %v", err)
	}
	l, err := leases.Grant(t.Context(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	return l.ID
}

// TestSQLiteAdmitTxn_LeasedMetaPutIsRefused: a put of a database's meta
// record that carries a lease is refused before anything is written, on
// either branch, for a new database and for a live one alike. Its expiry
// would delete the record outside the drop accounting and strand the slot.
func TestSQLiteAdmitTxn_LeasedMetaPutIsRefused(t *testing.T) {
	stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
	branches := map[string]func(op service.Op) ([]service.Compare, []service.Op, []service.Op){
		"success": func(op service.Op) ([]service.Compare, []service.Op, []service.Op) {
			return nil, []service.Op{op}, nil
		},
		"failure": func(op service.Op) ([]service.Compare, []service.Op, []service.Op) {
			return stale, nil, []service.Op{op}
		},
	}
	for name, build := range lockScenes {
		for branch, txn := range branches {
			for _, existing := range []bool{false, true} {
				sub := name + "/" + branch + "/new"
				if existing {
					sub = name + "/" + branch + "/live"
				}
				t.Run(sub, func(t *testing.T) {
					fakes := &admitFakes{allowed: true, max: 4}
					reg := build(t).registry
					svcs := gatedServices(t, reg, lockTenantA, fakes)
					w := gatedStore(t, svcs)
					lease := grantLease(t, reg)
					var want int64
					if existing {
						if err := createDatabase(t, w, 0x11); err != nil {
							t.Fatalf("create: %v", err)
						}
						want = 1
					}
					before, beforeFound := metaAt(t, w)
					metaKey, err := sqlitevfs.MetaKey(wiringDB)
					if err != nil {
						t.Fatalf("MetaKey: %v", err)
					}
					compares, success, failure := txn(service.Op{Type: service.OpPut, Key: metaKey, Value: []byte("raw"), LeaseID: lease})
					resp, err := svcs.Transaction.Execute(t.Context(), compares, success, failure)
					var rejected *service.CommandRejectedError
					if !errors.As(err, &rejected) || !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("leased meta put = %+v, %v; want a not-stored service.CommandRejectedError", resp, err)
					}
					after, afterFound := metaAt(t, w)
					if afterFound != beforeFound || !bytes.Equal(after, before) {
						t.Fatalf("meta record after a refused leased put: found %v, want %v (value changed %v)",
							afterFound, beforeFound, !bytes.Equal(after, before))
					}
					if usage, _ := fakes.counts(); usage != want {
						t.Fatalf("usage after a refused leased put = %d, want %d", usage, want)
					}
				})
			}
		}
	}
}

// TestSQLiteAdmitTxn_LeasedOrdinaryKeyIsNotRefused: a lease on an ordinary
// key is not refused by the meta-lease rule; only the meta record decides
// whether a database exists.
func TestSQLiteAdmitTxn_LeasedOrdinaryKeyIsNotRefused(t *testing.T) {
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			reg := build(t).registry
			svcs := gatedServices(t, reg, lockTenantA, fakes)
			ops := []service.Op{{Type: service.OpPut, Key: []byte("plain"), Value: []byte("v"), LeaseID: grantLease(t, reg)}}
			resp, err := svcs.Transaction.Execute(t.Context(), nil, ops, nil)
			if err != nil || resp == nil || !resp.Succeeded {
				t.Fatalf("leased put of an ordinary key = %+v, %v; want it applied", resp, err)
			}
		})
	}
}

// TestSQLiteAdmitTxn_FailureBranchWithoutMetaNeedsNoEntitlement: a compare
// whose failure branch writes only ordinary keys runs that branch without
// the creation entitlement, even when the success branch carries a fenced
// meta put of a live database. A failure branch that puts a meta record
// still needs it.
func TestSQLiteAdmitTxn_FailureBranchWithoutMetaNeedsNoEntitlement(t *testing.T) {
	stale := []service.Compare{{Key: []byte("other"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 1 << 40}}
	plain := []byte("plain")
	for name, build := range lockScenes {
		t.Run(name, func(t *testing.T) {
			fakes := &admitFakes{allowed: true, max: 4}
			svcs := gatedServices(t, build(t).registry, lockTenantA, fakes)
			w := gatedStore(t, svcs)
			if err := createDatabase(t, w, 0x11); err != nil {
				t.Fatalf("create: %v", err)
			}
			fakes.mu.Lock()
			fakes.allowed = false
			fakes.mu.Unlock()
			metaKey, err := sqlitevfs.MetaKey(wiringDB)
			if err != nil {
				t.Fatalf("MetaKey: %v", err)
			}
			success := []service.Op{{Type: service.OpPut, Key: metaKey, Value: []byte("raw")}}
			failure := []service.Op{{Type: service.OpPut, Key: plain, Value: []byte("v")}}
			resp, err := svcs.Transaction.Execute(t.Context(), stale, success, failure)
			if err != nil || resp == nil || resp.Succeeded {
				t.Fatalf("failure branch writing an ordinary key, unentitled = %+v, %v; want the failure branch applied", resp, err)
			}
			rev, err := w.backend.Revision(t.Context())
			if err != nil {
				t.Fatalf("Revision: %v", err)
			}
			if value, found, err := w.backend.GetAt(t.Context(), plain, rev); err != nil || !found || string(value) != "v" {
				t.Fatalf("ordinary key after the failure branch = %q, %v, %v; want \"v\"", value, found, err)
			}
			if usage, _ := fakes.counts(); usage != 1 {
				t.Fatalf("usage after the failure branch = %d, want 1", usage)
			}

			// A failure branch that puts the meta record still needs the
			// entitlement: it would re-create a database dropped meanwhile.
			metaFailure := []service.Op{{Type: service.OpPut, Key: metaKey, Value: []byte("raw")}}
			_, err = svcs.Transaction.Execute(t.Context(), stale, success, metaFailure)
			var ent *quota.EntitlementError
			if !errors.As(err, &ent) || !errors.Is(err, service.ErrNotStored) {
				t.Fatalf("unentitled failure branch putting a meta record = %v; want a not-stored quota.EntitlementError", err)
			}
		})
	}
}
