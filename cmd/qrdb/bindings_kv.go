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

package main

import (
	"context"
	"errors"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// KVBinding exposes key-value operations to the Wails frontend.
//
// Every method takes the database it is scoped to first, as MVCCBinding
// does; "" and "system" name the connection's default database.
type KVBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewKVBinding creates a new KVBinding backed by the given connection.
func NewKVBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *KVBinding {
	return &KVBinding{logger: log, conn: conn}
}

// scopedClient returns the connection's client scoped to database with the
// Go SDK's DatabaseScoped; "" and "system" keep the default database.
func scopedClient(conn *ConnectionBinding, database string) (*sdk.Client, error) {
	cl, err := conn.loadClient()
	if err != nil {
		return nil, err
	}
	return cl.DatabaseScoped(database)
}

// Put stores a key-value pair through Raft consensus.
func (b *KVBinding) Put(database string, key string, value string) error {
	b.logger.Debug("Put called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Put failed", "error", err)
		return err
	}
	if err := cl.KV().Put(context.Background(), key, []byte(value)); err != nil {
		b.logger.Error("Put failed", "key", key, "error", err)
		return err
	}
	b.logger.Debug("Put completed", "key", key)
	return nil
}

// Get retrieves the value for a key and returns it as a string.
func (b *KVBinding) Get(database string, key string) (string, error) {
	b.logger.Debug("Get called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return "", err
	}
	val, err := cl.KV().Get(context.Background(), key)
	if err != nil {
		b.logger.Error("Get failed", "key", key, "error", err)
		return "", err
	}
	b.logger.Debug("Get completed", "key", key)
	return string(val), nil
}

// Delete removes a key through Raft consensus.
func (b *KVBinding) Delete(database string, key string) error {
	b.logger.Debug("Delete called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if err := cl.KV().Delete(context.Background(), key); err != nil {
		b.logger.Error("Delete failed", "key", key, "error", err)
		return err
	}
	b.logger.Debug("Delete completed", "key", key)
	return nil
}

// List returns sorted keys matching the given prefix.
func (b *KVBinding) List(database string, prefix string) ([]string, error) {
	b.logger.Debug("List called", "database", database, "prefix", prefix)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	keys, err := cl.KV().List(context.Background(), prefix)
	if err != nil {
		b.logger.Error("List failed", "prefix", prefix, "error", err)
		return nil, err
	}
	b.logger.Debug("List completed", "prefix", prefix, "count", len(keys))
	return keys, nil
}

// Exists returns true when the key exists in the store. Only a typed
// key-not-found answers false; every other Get failure (a refusal, a sealed
// store, a lost connection) is returned, so the caller never reports it as a
// missing key.
func (b *KVBinding) Exists(database string, key string) (bool, error) {
	b.logger.Debug("Exists called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Exists failed", "error", err)
		return false, err
	}
	_, err = cl.KV().Get(context.Background(), key)
	if err != nil {
		var knf *transport.KeyNotFoundError
		if errors.As(err, &knf) {
			b.logger.Debug("Exists completed", "key", key, "exists", false)
			return false, nil
		}
		b.logger.Error("Exists failed", "key", key, "error", err)
		return false, err
	}
	b.logger.Debug("Exists completed", "key", key, "exists", true)
	return true, nil
}

// Scan returns all key-value pairs matching the given prefix as a
// string-to-string map suitable for JS interop.
func (b *KVBinding) Scan(database string, prefix string) (map[string]string, error) {
	b.logger.Debug("Scan called", "database", database, "prefix", prefix)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("Scan failed", "error", err)
		return nil, err
	}
	raw, err := cl.KV().Scan(context.Background(), prefix)
	if err != nil {
		b.logger.Error("Scan failed", "prefix", prefix, "error", err)
		return nil, err
	}
	result := make(map[string]string, len(raw))
	for k, v := range raw {
		result[k] = string(v)
	}
	b.logger.Debug("Scan completed", "prefix", prefix, "count", len(result))
	return result, nil
}

// PutWithMode stores a key-value pair with the named write mode ("sync",
// "wal_durable" or "batched"); an unknown mode is refused before any write.
func (b *KVBinding) PutWithMode(database string, key string, value string, mode string) error {
	b.logger.Debug("PutWithMode called", "database", database, "key", key, "mode", mode)
	wm, err := transport.ParseWriteMode(mode)
	if err != nil {
		return err
	}
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("PutWithMode failed", "error", err)
		return err
	}
	if err := cl.KV().Put(context.Background(), key, []byte(value), transport.WithWriteMode(wm)); err != nil {
		b.logger.Error("PutWithMode failed", "key", key, "error", err)
		return err
	}
	return nil
}

// GetWithConsistency reads a key at the named consistency level ("strong",
// "linearizable" or "eventual"); an unknown level is refused before the read.
func (b *KVBinding) GetWithConsistency(database string, key string, level string) (string, error) {
	b.logger.Debug("GetWithConsistency called", "database", database, "key", key, "level", level)
	cl, err := transport.ParseConsistencyLevel(level)
	if err != nil {
		return "", err
	}
	client, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("GetWithConsistency failed", "error", err)
		return "", err
	}
	val, err := client.KV().Get(context.Background(), key, transport.WithConsistency(cl))
	if err != nil {
		b.logger.Error("GetWithConsistency failed", "key", key, "error", err)
		return "", err
	}
	return string(val), nil
}

// PutIfAbsent stores value under key only when the key does not exist and
// reports whether it stored.
// errGuardedKVUnsupported is the answer of PutIfAbsent and CompareAndSwap on a
// connection whose transport does not carry the guarded write verbs.
var errGuardedKVUnsupported = errors.New("kv: this connection's transport does not support put-if-absent or compare-and-swap; connect over REST, gRPC, QUIC, Unix or embedded")

func (b *KVBinding) PutIfAbsent(database string, key string, value string) (bool, error) {
	b.logger.Debug("PutIfAbsent called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("PutIfAbsent failed", "error", err)
		return false, err
	}
	guarded, ok := cl.KV().(transport.GuardedKVClient)
	if !ok {
		return false, errGuardedKVUnsupported
	}
	stored, err := guarded.PutIfAbsent(context.Background(), key, []byte(value))
	if err != nil {
		b.logger.Error("PutIfAbsent failed", "key", key, "error", err)
		return false, err
	}
	return stored, nil
}

// CompareAndSwap replaces key's value with next only when its stored value
// equals expected, and reports whether it swapped. An absent key stays absent.
func (b *KVBinding) CompareAndSwap(database string, key string, expected string, next string) (bool, error) {
	b.logger.Debug("CompareAndSwap called", "database", database, "key", key)
	cl, err := scopedClient(b.conn, database)
	if err != nil {
		b.logger.Error("CompareAndSwap failed", "error", err)
		return false, err
	}
	guarded, ok := cl.KV().(transport.GuardedKVClient)
	if !ok {
		return false, errGuardedKVUnsupported
	}
	swapped, err := guarded.CompareAndSwap(context.Background(), key, []byte(expected), []byte(next))
	if err != nil {
		b.logger.Error("CompareAndSwap failed", "key", key, "error", err)
		return false, err
	}
	return swapped, nil
}
