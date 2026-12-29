//go:build qrdb_sql

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestIsSQLDataKey(t *testing.T) {
	collection := collectionSequenceName(&CollectionInfo{Name: "notes"})
	for key, want := range map[string]bool{
		tableCatalogPrefix + "shop/orders":           true,
		viewCatalogPrefix + "shop/recent":            true,
		tableDataPrefix + "1:a/b/c":                  true,
		tableIndexPrefix + "1:2:x":                   true,
		tableGenerationPrefix + "1":                  true,
		tableSequencePrefix + "shop:orders":          true,
		tableSequencePrefix + "shop:__usq:s":         true,
		databaseCollationKey:                         true,
		"acme/shop/" + tableDataPrefix + "1:x":       true,
		"acme/shop/" + tableSequencePrefix + "shop:": true,

		"":                               false,
		"plain":                          false,
		"acme/shop/plain":                false,
		"acme/" + tableDataPrefix + "1":  false,
		"a/b/c/" + tableDataPrefix + "1": false,
		"my" + tableDataPrefix + "1":     false,
		"__sys:privs/root":               false,
		tableSequencePrefix + "shop:" + collection:                false,
		"acme/shop/" + tableSequencePrefix + "shop:" + collection: false,
	} {
		if got := isSQLDataKey(key); got != want {
			t.Errorf("isSQLDataKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// sqlGatedHost is a gatedHost whose groups have activated every feature but
// sql-data, so a refusal can only be sql-data's.
type sqlGatedHost struct{ *gatedHost }

func (h sqlGatedHost) FeatureEnabled(shardID uint64, f feature.Feature) bool {
	return h.gatedHost.FeatureEnabled(shardID, f) || f != featuregate.SQLData
}

// On a group that has not activated sql-data every write of a SQL key is
// refused before it is proposed, on each path one can take; other writes, and
// transactions that only read or compare SQL keys, never ask the gate for it.
// Once the group activates it, the same SQL writes are proposed.
func TestSQLWrites_FollowTheGroupGate(t *testing.T) {
	ctx := context.Background()
	const row = "acme/shop/__tbl:1:1"
	put := func(key string) Op { return Op{Type: OpPut, Key: []byte(key), Value: []byte("v")} }
	nested := func(op Op) []Op {
		return []Op{{Type: OpTxn, Txn: &TxnOp{Failure: []Op{op}}}}
	}
	exec := func(ops, otherwise []Op) func(Host) error {
		return func(h Host) error {
			_, err := NewTransactionService(h, 1).Execute(ctx, nil, ops, otherwise)
			return err
		}
	}
	kvPuts := func(key string) map[string]func(Host) error {
		return map[string]func(Host) error{
			"kv put": func(h Host) error { return NewKVService(h, 1).Put(ctx, key, nil) },
			"kv put if absent": func(h Host) error {
				_, err := NewKVService(h, 1).PutIfAbsent(ctx, key, nil)
				return err
			},
			"kv put with mode": func(h Host) error {
				return NewKVService(h, 1).PutWithMode(ctx, key, nil, writemode.Sync)
			},
			"mvcc put": func(h Host) error { return NewMVCCKVService(h, 1).Put(ctx, key, nil) },
			"mvcc put if absent": func(h Host) error {
				_, err := NewMVCCKVService(h, 1).PutIfAbsent(ctx, key, nil)
				return err
			},
			"mvcc put with mode": func(h Host) error {
				return NewMVCCKVService(h, 1).PutWithMode(ctx, key, nil, writemode.Sync)
			},
		}
	}

	sqlWrites := kvPuts(row)
	sqlWrites["txn success"] = exec([]Op{put("plain"), put(row)}, nil)
	sqlWrites["txn failure"] = exec(nil, []Op{put(row)})
	sqlWrites["txn nested"] = exec(nested(put(row)), nil)
	sqlWrites["txn with mode"] = func(h Host) error {
		_, err := NewTransactionService(h, 1).ExecuteWithMode(ctx, nil, []Op{put(row)}, nil, writemode.Sync)
		return err
	}
	for name, write := range sqlWrites {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			// The answer is not decoded here, only whether the write was proposed.
			var refused *feature.NotActiveError
			if err := write(sqlGatedHost{&gatedHost{mockHost: inner}}); !errors.As(err, &refused) {
				t.Fatalf("inactive group: err %v, want *feature.NotActiveError", err)
			}
			if len(*cmds) != 0 {
				t.Fatalf("inactive group was proposed %d commands", len(*cmds))
			}
			if err := write(sqlGatedHost{&gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}}); errors.As(err, &refused) {
				t.Fatalf("active group refused the write: %v", err)
			}
			if len(*cmds) != 1 {
				t.Fatalf("active group was proposed %d commands, want 1", len(*cmds))
			}
		})
	}

	others := kvPuts("acme/shop/plain")
	others["txn plain"] = exec([]Op{put("plain")}, nil)
	others["txn read"] = exec([]Op{{Type: OpGet, Key: []byte(row)}}, nil)
	for name, call := range others {
		t.Run("other "+name, func(t *testing.T) {
			inner, _ := recordingHost(sm.Result{})
			host := &gatedHost{mockHost: inner}
			// A read in a branch may be refused for a feature of its own.
			_ = call(sqlGatedHost{host})
			for _, f := range host.asked {
				if f == featuregate.SQLData {
					t.Fatal("asked the gate for sql-data")
				}
			}
		})
	}
}
