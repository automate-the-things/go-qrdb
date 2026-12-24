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

package sqlitevfs

import (
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// RefuseKey refuses key with *service.SQLiteKeyError when it belongs to a
// SQLite database. Only the gated transaction service and the prefix move
// write a database's keys; every plain KV, MVCC and batch write refuses
// them, so a write cannot create a database without admission (row Q5) or
// tear one apart under its page store.
func RefuseKey(key []byte) error {
	if _, ok := DatabaseOfKey(key); ok {
		return &service.SQLiteKeyError{Key: string(key)}
	}
	return nil
}

// RefuseRange refuses the key range [start, end) with *service.SQLiteKeyError
// when it can hold a SQLite database's key: when it overlaps the keyspace
// under sqlite/. A nil end is the one key start (see RefuseKey).
func RefuseRange(start, end []byte) error {
	if end == nil {
		return RefuseKey(start)
	}
	root := []byte(keyRoot)
	rootEnd := append(root[:len(root)-1:len(root)-1], root[len(root)-1]+1)
	if bytes.Compare(start, rootEnd) < 0 && bytes.Compare(end, root) > 0 {
		return &service.SQLiteKeyError{Key: string(start)}
	}
	return nil
}

// RefuseBatch refuses ops when one of its puts or deletes writes a SQLite
// key (see RefuseKey).
func RefuseBatch(ops []service.Op) error {
	for _, op := range ops {
		if op.Type != service.OpPut && op.Type != service.OpDelete {
			continue
		}
		if err := RefuseKey(op.Key); err != nil {
			return err
		}
	}
	return nil
}

// GuardKV returns kv refusing writes to SQLite keys. A nil kv stays nil and
// an already guarded kv is returned unchanged.
func GuardKV(kv service.KVServicer) service.KVServicer {
	if kv == nil {
		return nil
	}
	if _, guarded := kv.(KeyGuardKV); guarded {
		return kv
	}
	return KeyGuardKV{KVServicer: kv}
}

// GuardBatch returns b refusing batches and imports that write SQLite keys.
// A nil b stays nil and an already guarded b is returned unchanged.
func GuardBatch(b service.BatchServicer) service.BatchServicer {
	if b == nil {
		return nil
	}
	if _, guarded := b.(KeyGuardBatch); guarded {
		return b
	}
	return KeyGuardBatch{BatchServicer: b}
}

// KeyGuardKV is a KVServicer that refuses writes to SQLite keys.
type KeyGuardKV struct {
	service.KVServicer
}

// Put refuses a SQLite key, else delegates.
func (k KeyGuardKV) Put(ctx context.Context, key string, value []byte) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return k.KVServicer.Put(ctx, key, value)
}

// PutWithMode refuses a SQLite key, else delegates.
func (k KeyGuardKV) PutWithMode(ctx context.Context, key string, value []byte, mode writemode.Mode) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return k.KVServicer.PutWithMode(ctx, key, value, mode)
}

// PutIfAbsent refuses a SQLite key, else delegates.
func (k KeyGuardKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return k.KVServicer.PutIfAbsent(ctx, key, value)
}

// CompareAndSwap refuses a SQLite key, else delegates.
func (k KeyGuardKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return k.KVServicer.CompareAndSwap(ctx, key, expected, next)
}

// Delete refuses a SQLite key, else delegates.
func (k KeyGuardKV) Delete(ctx context.Context, key string) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return k.KVServicer.Delete(ctx, key)
}

// DeleteWithMode refuses a SQLite key, else delegates.
func (k KeyGuardKV) DeleteWithMode(ctx context.Context, key string, mode writemode.Mode) error {
	if err := RefuseKey([]byte(key)); err != nil {
		return err
	}
	return k.KVServicer.DeleteWithMode(ctx, key, mode)
}

// CompareAndDelete refuses a SQLite key, else delegates.
func (k KeyGuardKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := RefuseKey([]byte(key)); err != nil {
		return false, err
	}
	return k.KVServicer.CompareAndDelete(ctx, key, expected)
}

// KeyGuardBatch is a BatchServicer that refuses batches and imports writing
// SQLite keys.
type KeyGuardBatch struct {
	service.BatchServicer
}

// Execute refuses a batch writing a SQLite key, else delegates.
func (b KeyGuardBatch) Execute(ctx context.Context, ops []service.Op) (*service.BatchResponse, error) {
	if err := RefuseBatch(ops); err != nil {
		return nil, err
	}
	return b.BatchServicer.Execute(ctx, ops)
}

// ExecuteWithMode refuses a batch writing a SQLite key, else delegates.
func (b KeyGuardBatch) ExecuteWithMode(ctx context.Context, ops []service.Op, mode writemode.Mode) (*service.BatchResponse, error) {
	if err := RefuseBatch(ops); err != nil {
		return nil, err
	}
	return b.BatchServicer.ExecuteWithMode(ctx, ops, mode)
}

// ImportCommit refuses every imported row whose key belongs to a SQLite
// database. Import proposes its rows directly (it never reaches Execute),
// so without this a tenant could import sqlite/<db>/meta or a page with no
// entitlement or count accounting and then build on it through a
// transaction (row Q5). The guard rides the request context, so it is
// checked on whichever node runs the commit, standalone or raft.
func (b KeyGuardBatch) ImportCommit(ctx context.Context, sessionID string) (*service.ImportResult, error) {
	return b.BatchServicer.ImportCommit(service.WithImportRowGuard(ctx, func(key string) error {
		return RefuseKey([]byte(key))
	}), sessionID)
}

// RefuseEntityKey refuses the entity (t, id) when its composed storage key
// (service.EntityKey) belongs to a SQLite database (see RefuseKey). Without
// it an entity write names sqlite/<db>/meta or a page directly and seeds a
// database past its entitlement and the count cap.
func RefuseEntityKey(t service.EntityType, id string) error {
	return RefuseKey([]byte(service.EntityKey(t, id)))
}

// PutEntity refuses an entity whose key is a SQLite key, else delegates.
func (k KeyGuardKV) PutEntity(ctx context.Context, req *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	if req != nil {
		if err := RefuseEntityKey(req.EntityType, req.ID); err != nil {
			return nil, err
		}
	}
	return k.KVServicer.PutEntity(ctx, req)
}

// DeleteEntity refuses an entity whose key is a SQLite key, else delegates.
func (k KeyGuardKV) DeleteEntity(ctx context.Context, req *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	if req != nil {
		if err := RefuseEntityKey(req.EntityType, req.ID); err != nil {
			return nil, err
		}
	}
	return k.KVServicer.DeleteEntity(ctx, req)
}

// ExecuteEntity refuses an entity batch when one of its ops names a SQLite
// key, else delegates. It proposes its ops directly, never through Execute,
// so the embedded method would bypass RefuseBatch.
func (b KeyGuardBatch) ExecuteEntity(ctx context.Context, req *service.BatchEntityRequest) (*service.BatchEntityResponse, error) {
	if req != nil {
		for _, op := range req.Ops {
			if err := RefuseEntityKey(op.EntityType, op.ID); err != nil {
				return nil, err
			}
		}
	}
	return b.BatchServicer.ExecuteEntity(ctx, req)
}

// GuardTxn returns txn refusing entity transactions that write SQLite keys.
// A nil txn stays nil and an already guarded txn is returned unchanged.
func GuardTxn(txn service.TransactionServicer) service.TransactionServicer {
	if txn == nil {
		return nil
	}
	if _, guarded := txn.(KeyGuardTxn); guarded {
		return txn
	}
	return KeyGuardTxn{TransactionServicer: txn}
}

// KeyGuardTxn is a TransactionServicer whose ExecuteEntity refuses a
// Success or Failure op naming a SQLite key. Plain Execute and
// ExecuteWithMode pass through: the VFS commits its pages there and the
// admission gate covers them. Entity compares are reads and stay allowed.
type KeyGuardTxn struct {
	service.TransactionServicer
}

// The lock service finds the base transaction service, and with it the
// fencing-token feature gate (go-qrdb#1088), through the guard.
var _ service.TransactionUnwrapper = KeyGuardTxn{}

// Unwrap returns the transaction service the guard decorates.
func (t KeyGuardTxn) Unwrap() service.TransactionServicer {
	return t.TransactionServicer
}

// ExecuteEntity refuses a transaction writing a SQLite key, else delegates.
func (t KeyGuardTxn) ExecuteEntity(ctx context.Context, req *service.TransactionEntityRequest) (*service.TransactionEntityResponse, error) {
	if req != nil {
		for _, ops := range [][]service.TransactionEntityOp{req.Success, req.Failure} {
			for _, op := range ops {
				if err := RefuseEntityKey(op.EntityType, op.ID); err != nil {
					return nil, err
				}
			}
		}
	}
	return t.TransactionServicer.ExecuteEntity(ctx, req)
}
