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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// refusedAttempts is how often each refusal is repeated: a refusal that kept
// its storage-byte reservation would grow the usage with every attempt.
const refusedAttempts = 3

// admittedQuotaScene is a quota scene whose registry also runs the SQLite
// admission gate over fakes, so the storage-byte quota sits outside it as
// in production.
func admittedQuotaScene(t *testing.T, scene lockSceneWith, fakes *admitFakes) *quotaScene {
	t.Helper()
	q := newQuotaScene(t, scene)
	rr, ok := q.registry.(*restServiceRegistry)
	if !ok {
		t.Fatalf("registry is %T, want *restServiceRegistry", q.registry)
	}
	rr.sqliteAdm = fakes.admission()
	txn, err := rr.TransactionService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	if _, quoted := txn.(*quotaTransactionService); !quoted {
		t.Fatalf("transaction servicer %T has no storage quota outside the gate", txn)
	}
	return q
}

// registryServices returns the scene's MVCC and transaction services as the
// registry resolves them: quota outside, SQLite gate inside.
func registryServices(t *testing.T, q *quotaScene) *DatabaseServices {
	t.Helper()
	mvcc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("MVCCService: %v", err)
	}
	txn, err := q.registry.TransactionService(lockTenantA, lockTestDB)
	if err != nil {
		t.Fatalf("TransactionService: %v", err)
	}
	return &DatabaseServices{MVCC: mvcc, Transaction: txn}
}

// TestSQLiteAdmission_RefusalsKeepNoStorageBytes: a SQLite create the gate
// refuses before proposing anything (unentitled, or at the sqlite_databases
// cap) gives its storage-byte reservation back, however often it repeats,
// and still answers the quota error the transports map.
func TestSQLiteAdmission_RefusalsKeepNoStorageBytes(t *testing.T) {
	cases := map[string]struct {
		fakes func() *admitFakes
		check func(error) bool
	}{
		"unentitled": {
			fakes: func() *admitFakes { return &admitFakes{allowed: false} },
			check: func(err error) bool {
				var ent *quota.EntitlementError
				return errors.As(err, &ent) && ent.Feature == quota.FeatureSQLiteVFS
			},
		},
		"cap": {
			fakes: func() *admitFakes { return &admitFakes{allowed: true, max: 1, usage: 1} },
			check: func(err error) bool {
				var exceeded *quota.ExceededError
				return errors.As(err, &exceeded) && exceeded.Resource == quota.ResourceSQLiteDatabases
			},
		},
	}
	for name, scene := range lockScenesWith {
		for refusal, tc := range cases {
			t.Run(name+"/"+refusal, func(t *testing.T) {
				q := admittedQuotaScene(t, scene, tc.fakes())
				w := gatedStore(t, registryServices(t, q))
				before := q.acct.Usage(lockTenantA)
				for i := range refusedAttempts {
					err := createDatabase(t, w, byte(0x11+i))
					if !tc.check(err) {
						t.Fatalf("attempt %d: create = %v, want the %s quota error", i, err, refusal)
					}
					if !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("attempt %d: refusal %v is not service.ErrNotStored", i, err)
					}
				}
				if after := q.acct.Usage(lockTenantA); after != before {
					t.Fatalf("storage usage after %d refused creates = %d, want %d", refusedAttempts, after, before)
				}
				assertNoMeta(t, w)
			})
		}
	}
}

// TestSQLiteAdmission_MovePrefixRefusalKeepsNoStorageBytes: a MovePrefix
// whose moved meta record the gate refuses gives its storage-byte
// reservation back.
func TestSQLiteAdmission_MovePrefixRefusalKeepsNoStorageBytes(t *testing.T) {
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := admittedQuotaScene(t, scene, &admitFakes{allowed: false, max: 1})
			txn, err := q.registry.TransactionService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("TransactionService: %v", err)
			}
			seed := []service.Op{{Type: service.OpPut, Key: []byte("seed/" + wiringDB + "/meta"), Value: []byte("staged")}}
			if resp, err := txn.Execute(t.Context(), nil, seed, nil); err != nil || resp == nil || !resp.Succeeded {
				t.Fatalf("seed: %+v, %v", resp, err)
			}
			mvcc, err := q.registry.MVCCService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("MVCCService: %v", err)
			}
			mover, ok := mvcc.(service.PrefixMover)
			if !ok {
				t.Fatalf("MVCC servicer %T is no PrefixMover", mvcc)
			}
			before := q.acct.Usage(lockTenantA)
			moveIn := &service.MovePrefixRequest{
				Src: "seed/", Dst: "sqlite/", ExpectedKeys: 1,
				Ops: []service.Op{{Type: service.OpPut, Key: []byte("extra"), Value: []byte("bytes the move reserves")}},
			}
			for i := range refusedAttempts {
				_, err := mover.MovePrefix(t.Context(), moveIn)
				var ent *quota.EntitlementError
				if !errors.As(err, &ent) || !errors.Is(err, service.ErrNotStored) {
					t.Fatalf("attempt %d: move = %v, want a not-stored quota.EntitlementError", i, err)
				}
			}
			if after := q.acct.Usage(lockTenantA); after != before {
				t.Fatalf("storage usage after %d refused moves = %d, want %d", refusedAttempts, after, before)
			}
		})
	}
}

// TestSQLiteKeyGuard_RefusedKVWritesKeepNoStorageBytes: a KV write into a
// SQLite database's keys is refused by the key guard before anything is
// proposed, so the storage-byte quota outside it gives the reservation
// back, however often the write repeats.
func TestSQLiteKeyGuard_RefusedKVWritesKeepNoStorageBytes(t *testing.T) {
	const key = "sqlite/app/meta"
	value := []byte("a nonempty value the quota reserves bytes for")
	for name, scene := range lockScenesWith {
		t.Run(name, func(t *testing.T) {
			q := admittedQuotaScene(t, scene, &admitFakes{allowed: true})
			kv, err := q.registry.KVService(lockTenantA, lockTestDB)
			if err != nil {
				t.Fatalf("KVService: %v", err)
			}
			before := q.acct.Usage(lockTenantA)
			for i := range refusedAttempts {
				writes := map[string]error{"Put": kv.Put(t.Context(), key, value)}
				_, writes["PutIfAbsent"] = kv.PutIfAbsent(t.Context(), key, value)
				_, writes["CompareAndSwap"] = kv.CompareAndSwap(t.Context(), key, []byte("x"), value)
				for op, err := range writes {
					var owned *service.SQLiteKeyError
					if !errors.As(err, &owned) || !errors.Is(err, service.ErrNotStored) {
						t.Fatalf("attempt %d: %s = %v, want a not-stored SQLiteKeyError", i, op, err)
					}
				}
			}
			if after := q.acct.Usage(lockTenantA); after != before {
				t.Fatalf("storage usage after %d refused writes = %d, want %d", refusedAttempts, after, before)
			}
		})
	}
}
