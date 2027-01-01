//go:build qrdb_sql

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
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

func TestIsSQLDataKey(t *testing.T) {
	collection := collectionSequenceName(&CollectionInfo{Name: "notes"})
	for key, want := range map[string]bool{
		tableCatalogPrefix + "shop/orders":                true,
		viewCatalogPrefix + "shop/recent":                 true,
		tableDataPrefix + "1:a/b/c":                       true,
		tableIndexPrefix + "1:2:x":                        true,
		tableGenerationPrefix + "1":                       true,
		tableSequencePrefix + "shop:orders":               true,
		tableSequencePrefix + "shop:__usq:s":              true,
		databaseCollationKey:                              true,
		privilegeLatchKey("shop"):                         true,
		"acme/shop/" + privilegeGranteeKey("shop", "app"): true,
		// A SQL sequence whose own name or database holds a collection's prefix.
		tableSequenceKey("shop", UserSequenceName("x:__collection:y")):                true,
		tableSequenceKey("a:__collection:b", UserSequenceName("s")):                   true,
		tableSequenceKey("a:__collection", TableRowIDSequenceName(1)):                 true,
		"acme/shop/" + tableSequenceKey("shop", UserSequenceName("x:__collection:y")): true,
		"acme/shop/" + tableDataPrefix + "1:x":                                        true,
		"acme/shop/" + tableSequencePrefix + "shop:":                                  true,

		tableSequenceKey("a:__collection:b", TableAutoIncrementSequenceName(7)): true,
		tableSequenceKey("a:__collection:b", TableRowIDSequenceName(7)):         true,
		tableSequenceKey("a:__collection:b", tableIDSequenceName):               true,

		tableSequenceKey("shop", collectionSequenceName(&CollectionInfo{Name: "a:b", Incarnation: "3f"})):             false,
		tableSequenceKey("shop", collectionSequenceName(&CollectionInfo{Name: "notes:__archive", Incarnation: "3f"})): false,
		tableSequenceKey("shop", collectionSequenceName(&CollectionInfo{Name: "audit:__daily"})):                      false,
		tableSequenceKey("a:b", collectionSequenceName(&CollectionInfo{Name: "audit:__rowid:x1"})):                    false,

		"":                               false,
		"plain":                          false,
		"acme/shop/plain":                false,
		"acme/" + tableDataPrefix + "1":  false,
		"a/b/c/" + tableDataPrefix + "1": false,
		"my" + tableDataPrefix + "1":     false,
		"__sys:privs":                    false,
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
// refused before it is proposed, on each path one can take; other writes,
// deletes, and transactions that only read or compare SQL keys, never ask the
// gate for it.
// Once the group activates it, the same SQL writes are proposed.
func TestSQLWrites_FollowTheGroupGate(t *testing.T) {
	ctx := context.Background()
	const row = "acme/shop/__tbl:1:1"
	put := func(key string) Op { return Op{Type: OpPut, Key: []byte(key), Value: []byte("v")} }
	del := func(key string) Op { return Op{Type: OpDelete, Key: []byte(key)} }
	nested := func(op Op) []Op {
		return []Op{{Type: OpTxn, Txn: &TxnOp{Failure: []Op{op}}}}
	}
	exec := func(ops, otherwise []Op, compares ...Compare) func(Host) error {
		return func(h Host) error {
			_, err := NewTransactionService(h, 1).Execute(ctx, compares, ops, otherwise)
			return err
		}
	}
	absent := Compare{Key: []byte("plain"), Target: CompareVersion, Result: CompareEqual}
	batch := func(ops ...Op) func(Host) error {
		return func(h Host) error {
			_, err := NewBatchService(h, 1).Execute(ctx, ops)
			return err
		}
	}
	entityBatch := func(opType, key string) func(Host) error {
		entityType, id, _ := strings.Cut(key, "/")
		return func(h Host) error {
			_, err := NewBatchService(h, 1).ExecuteEntity(ctx, &BatchEntityRequest{
				Ops: []BatchEntityOp{{Type: opType, EntityType: EntityType(entityType), ID: id}},
			})
			return err
		}
	}
	entityTxn := func(opType, key string) func(Host) error {
		entityType, id, _ := strings.Cut(key, "/")
		return func(h Host) error {
			_, err := NewTransactionService(h, 1).ExecuteEntity(ctx, &TransactionEntityRequest{
				Compares: []EntityCompare{{EntityType: "other", ID: "plain", Target: CompareVersion, Result: CompareEqual}},
				Failure:  []TransactionEntityOp{{Type: opType, EntityType: EntityType(entityType), ID: id}},
			})
			return err
		}
	}
	importRow := func(key string, transactional bool) func(Host) error {
		return func(h Host) error {
			_, err := (&BatchService{host: h, shardID: 1}).importRecords(ctx,
				[]map[string]string{{"k": "plain"}, {"k": strings.TrimPrefix(key, "acme/shop/")}},
				ImportOptions{KeyField: "k", ValueMode: "row", KeyPrefix: "acme/shop/", Transactional: transactional})
			return err
		}
	}
	move := func(dst string, ops ...Op) func(Host) error {
		return func(h Host) error {
			_, err := (&MVCCKVService{host: h, shardID: 1}).MovePrefix(ctx,
				&MovePrefixRequest{Src: "staged/", Dst: dst, ExpectedKeys: 1, Ops: ops})
			return err
		}
	}
	kvPuts := func(key string) map[string]func(Host) error {
		return map[string]func(Host) error{
			"kv compare and swap": func(h Host) error {
				_, err := NewKVService(h, 1).CompareAndSwap(ctx, key, nil, nil)
				return err
			},
			"kv put entity": func(h Host) error {
				entityType, id, _ := strings.Cut(key, "/")
				_, err := NewKVService(h, 1).PutEntity(ctx, &PutEntityRequest{EntityType: EntityType(entityType), ID: id, Data: []byte("v")})
				return err
			},
			"mvcc put entity": func(h Host) error {
				entityType, id, _ := strings.Cut(key, "/")
				_, err := NewMVCCKVService(h, 1).PutEntity(ctx, &PutEntityRequest{EntityType: EntityType(entityType), ID: id, Data: []byte("v")})
				return err
			},
			"mvcc compare and swap": func(h Host) error {
				_, err := NewMVCCKVService(h, 1).CompareAndSwap(ctx, key, nil, nil)
				return err
			},
			"mvcc put with lease": func(h Host) error {
				_, err := NewMVCCKVService(h, 1).PutWithLease(ctx, key, nil, 7)
				return err
			},
			"mvcc put with lease and mode": func(h Host) error {
				_, err := NewMVCCKVService(h, 1).PutWithLeaseAndMode(ctx, key, nil, 7, writemode.Sync)
				return err
			},
			"mvcc move prefix":           move(key),
			"mvcc move prefix op":        move("acme/shop/moved/", put(key)),
			"batch":                      batch(put("plain"), put(key)),
			"batch entity":               entityBatch("put", key),
			"txn entity":                 entityTxn("put", key),
			"batch import":               importRow(key, false),
			"batch import transactional": importRow(key, true),
			"batch with mode": func(h Host) error {
				_, err := NewBatchService(h, 1).ExecuteWithMode(ctx, []Op{put(key)}, writemode.Sync)
				return err
			},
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
	sqlWrites["txn failure"] = exec(nil, []Op{put(row)}, absent)
	sqlWrites["txn nested"] = exec(nested(put(row)), nil)
	sqlWrites["txn with mode"] = func(h Host) error {
		_, err := NewTransactionService(h, 1).ExecuteWithMode(ctx, nil, []Op{put(row)}, nil, writemode.Sync)
		return err
	}
	sqlWrites["batch entity without namespace"] = entityBatch("put", tableCatalogPrefix+"shop/orders")
	sqlWrites["txn entity without namespace"] = entityTxn("put", tableCatalogPrefix+"shop/orders")
	for name, write := range sqlWrites {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			inner.syncReadFn = listsSource("staged/x")
			// The answer is not decoded here, only whether the write was proposed.
			var refused *feature.NotActiveError
			if err := write(sqlGatedHost{&gatedHost{mockHost: inner}}); !errors.As(err, &refused) {
				t.Fatalf("inactive group: err %v, want *feature.NotActiveError", err)
			} else if !errors.Is(err, ErrNotStored) {
				t.Fatalf("inactive group: err %v is not marked ErrNotStored", err)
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
	// Without compares the failure branch never runs.
	others["txn unconditional failure"] = exec(nil, []Op{put(row)})
	others["txn read"] = exec([]Op{{Type: OpGet, Key: []byte(row)}}, nil)
	others["kv delete"] = func(h Host) error { return NewKVService(h, 1).Delete(ctx, row) }
	others["mvcc delete"] = func(h Host) error { return NewMVCCKVService(h, 1).Delete(ctx, row) }
	others["txn delete"] = exec([]Op{del(row)}, nil)
	others["batch read"] = batch(Op{Type: OpGet, Key: []byte(row)}, put("plain"))
	others["batch delete"] = batch(del(row))
	others["batch entity delete"] = entityBatch("delete", row)
	others["txn entity delete"] = entityTxn("delete", row)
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

// listsSource answers a prefix move's listing of its source with keys.
func listsSource(keys ...string) func(context.Context, uint64, any) (any, error) {
	return func(context.Context, uint64, any) (any, error) {
		listed := &MVCCRangeResult{}
		for _, key := range keys {
			listed.KeyValues = append(listed.KeyValues, &KeyValue{Key: []byte(key)})
		}
		return listed, nil
	}
}

// A moved key is the destination prefix and the rest of its source key: a
// move asks for sql-data when that is a SQL key, however little of it the
// destination names, and does not when it is an ordinary one.
func TestMovePrefix_AsksWhenAMovedKeyIsSQLData(t *testing.T) {
	const none = "-"
	for dst, rest := range map[string]struct{ sql, plain string }{
		"acme":                          {"/shop/__tbl:1", "/shop/item"},
		"acme/":                         {"shop/__tbl:1", "shop/item"},
		"acme/sh":                       {"op/__tbl:1", "op/item"},
		"acme/shop/":                    {"__tbl:1", "item"},
		"acme/shop/__tb":                {"l:1", "x"},
		"acme/shop/__sys:db/coll":       {"ation", "ations"},
		"acme/shop/" + tableDataPrefix:  {"1", none},
		"acme/shop/__seq:shop:__usq:":   {"s", none},
		"acme/shop/__seq:shop:":         {"__usq:s", "__collection:c"},
		"acme/shop/__sys:privs/":        {"app", none},
		"__tb":                          {"l:1", "x"},
		"__sys:ta":                      {strings.TrimPrefix(tableCatalogPrefix, "__sys:ta") + "x", "x"},
		tableCatalogPrefix + "shop/":    {"orders", none},
		databaseCollationKey:            {"", "x"},
		"live/":                         {"shop/__tbl:1", "item"},
		"acme/shop/moved/":              {none, "__tbl:1"},
		"acme/shop/__tbx":               {none, "l:1"},
		databaseCollationKey + "/x/y/z": {none, "x"},
		"sqlite/app/page/":              {none, "__tbl:1"},
		"acme/shop/sqlite/app/page/":    {none, "__tbl:1"},
		"/acme/shop/":                   {none, "__tbl:1"},
		"acme//shop/":                   {none, "__tbl:1"},
	} {
		move := func(rest string) (host *mockHost, cmds *[][]byte, run func(Host) error) {
			host, cmds = recordingHost(sm.Result{})
			host.syncReadFn = listsSource("staged/" + rest)
			return host, cmds, func(h Host) error {
				_, err := (&MVCCKVService{host: h, shardID: 1}).MovePrefix(context.Background(),
					&MovePrefixRequest{Src: "staged/", Dst: dst, ExpectedKeys: 1})
				return err
			}
		}
		t.Run(dst+" ordinary", func(t *testing.T) {
			if rest.plain == none {
				return
			}
			inner, cmds, run := move(rest.plain)
			if err := run(sqlGatedHost{&gatedHost{mockHost: inner}}); err != nil || len(*cmds) != 1 {
				t.Fatalf("inactive group: err %v after %d commands, want the move proposed", err, len(*cmds))
			}
		})
		t.Run(dst+" SQL", func(t *testing.T) {
			if rest.sql == none {
				return
			}
			inner, cmds, run := move(rest.sql)
			err := run(sqlGatedHost{&gatedHost{mockHost: inner}})
			var refused *feature.NotActiveError
			if !errors.As(err, &refused) || refused.Feature != featuregate.SQLData || !errors.Is(err, ErrNotStored) {
				t.Fatalf("inactive group: err %v, want a sql-data *feature.NotActiveError marked ErrNotStored", err)
			}
			if len(*cmds) != 0 {
				t.Fatalf("inactive group was proposed %d commands", len(*cmds))
			}
			if err := run(sqlGatedHost{&gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}}); err != nil || len(*cmds) != 1 {
				t.Fatalf("active group: err %v after %d commands, want the move proposed", err, len(*cmds))
			}
		})
	}
}

// A source with more keys than a move can pin, or whose pinned keys outgrow a
// command, counts as one that holds SQL data.
func TestMovePrefix_AsksForASourceItCannotPin(t *testing.T) {
	long := strings.Repeat("k", protocol.MaxClientKeyLength-100)
	for name, tc := range map[string]struct {
		keys int
		rest string
	}{
		"too many keys":  {maxPinnedMoveKeys + 1, ""},
		"too many bytes": {maxPinnedMoveBytes/len(long) + 1, long},
	} {
		t.Run(name, func(t *testing.T) {
			keys := make([]string, tc.keys)
			for i := range keys {
				keys[i] = fmt.Sprintf("staged/%d%s", i, tc.rest)
			}
			inner, cmds := recordingHost(sm.Result{})
			inner.syncReadFn = listsSource(keys...)
			var refused *feature.NotActiveError
			_, err := (&MVCCKVService{host: sqlGatedHost{&gatedHost{mockHost: inner}}, shardID: 1}).MovePrefix(context.Background(),
				&MovePrefixRequest{Src: "staged/", Dst: "live/", ExpectedKeys: int64(tc.keys)})
			if !errors.As(err, &refused) || len(*cmds) != 0 {
				t.Fatalf("err %v after %d commands, want *feature.NotActiveError after none", err, len(*cmds))
			}
		})
	}
}

// An entity request may name another shard than its service's. The gate is
// asked for the group the command goes to, whatever the service's own group
// has activated.
func TestSQLEntityWrites_FollowTheRequestedShardsGate(t *testing.T) {
	ctx := context.Background()
	const row = "shop/__tbl:1:1"
	for name, write := range map[string]func(Host) error{
		"batch": func(h Host) error {
			_, err := NewBatchService(h, 1).ExecuteEntity(ctx, &BatchEntityRequest{
				Ops:     []BatchEntityOp{{Type: "put", EntityType: "acme", ID: row}},
				ShardID: 2,
			})
			return err
		},
		"txn": func(h Host) error {
			_, err := NewTransactionService(h, 1).ExecuteEntity(ctx, &TransactionEntityRequest{
				Success: []TransactionEntityOp{{Type: "put", EntityType: "acme", ID: row}},
				ShardID: 2,
			})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			var refused *feature.NotActiveError
			if err := write(sqlGatedHost{&gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}}}); !errors.As(err, &refused) {
				t.Fatalf("inactive shard 2: err %v, want *feature.NotActiveError", err)
			}
			if refused.ShardID != 2 || len(*cmds) != 0 {
				t.Fatalf("refused for shard %d after %d commands, want shard 2 and none", refused.ShardID, len(*cmds))
			}
			if err := write(sqlGatedHost{&gatedHost{mockHost: inner, enabled: map[uint64]bool{2: true}}}); errors.As(err, &refused) {
				t.Fatalf("active shard 2 refused the write: %v", err)
			}
			if len(*cmds) != 1 {
				t.Fatalf("active shard 2 was proposed %d commands, want 1", len(*cmds))
			}
		})
	}
}

// An entity operation type that stores a value by another command than put
// asks for sql-data as well; a delete and a read do not.
func TestSQLDataEntityOps_EveryStoringTypeAsks(t *testing.T) {
	added := map[string]byte{"put-if-absent": protocol.OpMVCCPutIfAbsent, "get": protocol.OpMVCCRange}
	for opType, code := range added {
		if _, taken := entityOpTypeHandlers[opType]; taken {
			t.Fatalf("entity operation type %q exists", opType)
		}
		entityOpTypeHandlers[opType] = code
	}
	t.Cleanup(func() {
		for opType := range added {
			delete(entityOpTypeHandlers, opType)
		}
	})

	for opType, want := range map[string]bool{"put": true, "put-if-absent": true, "delete": false, "get": false} {
		host := sqlGatedHost{&gatedHost{mockHost: &mockHost{}}}
		for form, err := range map[string]error{
			"batch": sqlEntityOpsWriteAllowed(host, 1, []BatchEntityOp{{Type: opType, EntityType: "acme", ID: "shop/__tbl:1:1"}}),
			"txn":   sqlEntityOpsWriteAllowed(host, 1, nil, []TransactionEntityOp{{Type: opType, EntityType: "acme", ID: "shop/__tbl:1:1"}}),
		} {
			var refused *feature.NotActiveError
			if got := errors.As(err, &refused); got != want {
				t.Errorf("%s %s: err %v, want refused %v", form, opType, err, want)
			}
		}
	}
}
