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

package engine_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// E1 (docs/plans/923.md, Group 3): after the store is sealed every KV and
// MVCC read and iteration fails with the store's typed sealed error, never
// "not found", an empty result or a cached value; the same after a restart
// into the sealed state; after unseal every key written before the seal
// reads back. The stores are the real pebble and file stores over a real
// seal.StorageBarrier and atrest.Encryptor.

const sealTestPassphrase = "engine-seal-test-passphrase"

type sealedStore struct {
	name string
	// open opens the store at dir encrypted under enc.
	open func(dir string, enc *atrest.Encryptor) (storage.Storage, error)
	// isSealed reports whether err is this store's typed sealed error.
	isSealed func(err error) bool
}

func sealedStores() []sealedStore {
	return []sealedStore{
		{
			name: "pebble",
			open: func(dir string, enc *atrest.Encryptor) (storage.Storage, error) {
				cfg := pebblestore.TestConfig(dir)
				cfg.FS = pebblestore.WrapVFS(nil, enc.Wrap)
				return pebblestore.New(cfg)
			},
			isSealed: func(err error) bool {
				var sealed *pebblestore.SealedError
				return errors.As(err, &sealed)
			},
		},
		{
			name: "file",
			open: func(dir string, enc *atrest.Encryptor) (storage.Storage, error) {
				return filestore.New(dir, filestore.WithEncryptor(enc))
			},
			isSealed: func(err error) bool {
				var sealed *filestore.SealedError
				return errors.As(err, &sealed)
			},
		},
	}
}

func newEngineSealBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	strategy, err := seal.NewSoftwareStrategy(context.Background(), []byte(sealTestPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	barrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{
		RootKeyPath:  "engine-seal-test-root-key",
		DeploymentID: 1,
	}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := barrier.Initialize(context.Background(), sealCreds()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := barrier.Unseal(context.Background(), sealCreds()); err != nil && !strings.Contains(err.Error(), "already unsealed") {
		t.Fatalf("Unseal: %v", err)
	}
	return barrier
}

func sealCreds() seal.Credentials {
	return seal.MustCredentials(context.Background(), []byte(sealTestPassphrase))
}

func encodeSealCmd(cmd []byte, err error) []byte {
	if err != nil {
		panic(fmt.Sprintf("encode: %v", err))
	}
	return cmd
}

// sealEngine is the engine under test: a KV or an MVCC engine over stg.
type sealEngine interface {
	Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error
	Lookup(ctx context.Context, query interface{}) (interface{}, error)
	Close(ctx context.Context) error
}

type engineKind struct {
	open func(t *testing.T, stg storage.Storage) sealEngine
	put  func(t *testing.T, key, value string) []byte
	// get reads key: (value, found, err).
	get func(ctx context.Context, e sealEngine, key string) ([]byte, bool, error)
	// scan lists the keys under prefix.
	scan []func(ctx context.Context, e sealEngine, prefix string) (interface{}, error)
}

var sealKeys = map[string]string{"acct/1": "alpha", "acct/2": "bravo", "acct/3": "charlie"}

func runReadAfterSeal(t *testing.T, kind engineKind) {
	for _, st := range sealedStores() {
		t.Run(st.name, func(t *testing.T) {
			ctx := context.Background()
			barrier := newEngineSealBarrier(t)
			enc := atrest.New(barrier)
			dir := t.TempDir()

			stg, err := st.open(dir, enc)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			eng := kind.open(t, stg)
			idx := uint64(0)
			for k, v := range sealKeys {
				idx++
				if err := eng.Update(ctx, []sm.Entry{{Index: idx, Cmd: kind.put(t, k, v)}}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("Update %s: %v", k, err)
				}
			}
			for _, cmd := range [][]byte{
				encodeSealCmd(protocol.EncodeVectorNamespaceCreate(protocol.VectorNamespaceCreateParams{Name: sealVectorNamespace, Dimension: 1})),
				encodeSealCmd(protocol.EncodeVectorUpsert(sealVectorNamespace, 0, protocol.VectorUpsertParams{Embedding: []float32{1}})),
			} {
				idx++
				results := make([]sm.Result, 1)
				if err := eng.Update(ctx, []sm.Entry{{Index: idx, Cmd: cmd}}, results); err != nil {
					t.Fatalf("vector Update: %v", err)
				}
				if refusal, refused := protocol.DecodeAppError(results[0].Data); refused {
					t.Fatalf("vector Update refused: %v", refusal)
				}
			}
			assertVectorFound(ctx, t, eng)
			// Warm every cache: the reads below must not be served from one.
			for k, v := range sealKeys {
				got, found, err := kind.get(ctx, eng, k)
				if err != nil || !found || string(got) != v {
					t.Fatalf("get %s before seal = %q, %v, %v; want %q", k, got, found, err, v)
				}
			}
			snap, err := stg.Snapshot()
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}

			if err := barrier.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			assertSealedReads(ctx, t, kind, st, eng)
			if v, err := snap.Get([]byte("acct/1")); !st.isSealed(err) {
				t.Errorf("snapshot Get under seal = %q, %v; want the store's sealed error", v, err)
			}
			it := snap.NewIterator(nil)
			if it.SeekToFirst() {
				t.Errorf("snapshot iteration under seal found %q", it.Key())
			}
			if err := it.Error(); !st.isSealed(err) {
				t.Errorf("snapshot iteration under seal = %v; want the store's sealed error", err)
			}
			_ = it.Close()
			_ = snap.Close()

			// A read-modify-write under the seal writes nothing.
			err = eng.Update(ctx, []sm.Entry{{Index: idx + 1, Cmd: kind.put(t, "acct/1", "overwritten")}}, make([]sm.Result, 1))
			if err == nil {
				t.Fatalf("Update under seal succeeded; want a refusal")
			}

			// Restart into the sealed state.
			_ = eng.Close(ctx)
			_ = stg.Close()
			if reopened, err := st.open(dir, enc); err == nil {
				eng = kind.open(t, reopened)
				assertSealedReads(ctx, t, kind, st, eng)
				_ = eng.Close(ctx)
				_ = reopened.Close()
			} else if !st.isSealed(err) {
				t.Fatalf("reopen under seal = %v; want the store's sealed error", err)
			}

			// Unseal: every key written before the seal is back, unchanged.
			if err := barrier.Unseal(ctx, sealCreds()); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			stg, err = st.open(dir, enc)
			if err != nil {
				t.Fatalf("reopen after unseal: %v", err)
			}
			eng = kind.open(t, stg)
			defer func() { _ = stg.Close() }()
			defer func() { _ = eng.Close(ctx) }()
			for k, v := range sealKeys {
				got, found, err := kind.get(ctx, eng, k)
				if err != nil || !found || string(got) != v {
					t.Errorf("get %s after unseal = %q, %v, %v; want %q", k, got, found, err, v)
				}
			}
			assertVectorFound(ctx, t, eng)
		})
	}
}

func assertSealedReads(ctx context.Context, t *testing.T, kind engineKind, st sealedStore, eng sealEngine) {
	t.Helper()
	for k := range sealKeys {
		if v, found, err := kind.get(ctx, eng, k); !st.isSealed(err) {
			t.Errorf("get %s under seal = %q, found=%v, %v; want the store's sealed error", k, v, found, err)
		}
	}
	if v, found, err := kind.get(ctx, eng, "acct/absent"); !st.isSealed(err) {
		t.Errorf("get of an absent key under seal = %q, found=%v, %v; want the sealed error, not not-found", v, found, err)
	}
	for i, scan := range kind.scan {
		if res, err := scan(ctx, eng, "acct/"); !st.isSealed(err) {
			t.Errorf("scan %d under seal = %v, %v; want the store's sealed error", i, res, err)
		}
	}
	// The vector index answers from memory: the search must ask the store. An
	// absent namespace is refused too, not reported as not found.
	for _, ns := range []string{sealVectorNamespace, "absent"} {
		if res, err := searchSealVector(ctx, eng, ns); !st.isSealed(err) {
			t.Errorf("vector search of %q under seal = %v, %v; want the store's sealed error", ns, res, err)
		}
	}
}

const sealVectorNamespace = "seal-vectors"

func searchSealVector(ctx context.Context, eng sealEngine, namespace string) (interface{}, error) {
	return eng.Lookup(ctx, service.VectorSearchQuery{Namespace: namespace, Query: []float32{1}, K: 1})
}

func assertVectorFound(ctx context.Context, t *testing.T, eng sealEngine) {
	t.Helper()
	res, err := searchSealVector(ctx, eng, sealVectorNamespace)
	if err != nil {
		t.Fatalf("vector search of an unsealed store: %v", err)
	}
	if hits, ok := res.([]service.VectorSearchHit); !ok || len(hits) != 1 {
		t.Fatalf("vector search of an unsealed store = %v; want one hit", res)
	}
}

func TestKVEngine_ReadAfterSeal_FailsClosed(t *testing.T) {
	runReadAfterSeal(t, engineKind{
		open: func(t *testing.T, stg storage.Storage) sealEngine {
			e := engine.NewKVEngine(stg, engine.WithKVVectorIndex("", nil))
			if err := e.WarmVectorIndex(); err != nil {
				t.Fatalf("WarmVectorIndex: %v", err)
			}
			return e
		},
		put: func(t *testing.T, key, value string) []byte {
			return encodeSealCmd(kv.EncodePut([]byte(key), []byte(value)))
		},
		get: func(ctx context.Context, e sealEngine, key string) ([]byte, bool, error) {
			res, err := e.Lookup(ctx, []byte(key))
			if err != nil {
				return nil, false, err
			}
			v, _ := res.([]byte)
			return v, v != nil, nil
		},
		scan: []func(ctx context.Context, e sealEngine, prefix string) (interface{}, error){
			func(ctx context.Context, e sealEngine, prefix string) (interface{}, error) {
				return e.Lookup(ctx, kv.ListQuery{Prefix: prefix})
			},
			func(ctx context.Context, e sealEngine, prefix string) (interface{}, error) {
				return e.Lookup(ctx, &statemachine.PrefixQuery{Prefix: []byte(prefix)})
			},
		},
	})
}

func TestMVCCEngine_ReadAfterSeal_FailsClosed(t *testing.T) {
	runReadAfterSeal(t, engineKind{
		open: func(t *testing.T, stg storage.Storage) sealEngine {
			e, err := engine.NewMVCCEngine(stg, engine.WithMVCCVectorIndex("", nil))
			if err != nil {
				t.Fatalf("NewMVCCEngine: %v", err)
			}
			if err := e.WarmVectorIndex(); err != nil {
				t.Fatalf("WarmVectorIndex: %v", err)
			}
			return e
		},
		put: func(t *testing.T, key, value string) []byte {
			return encodeSealCmd(protocol.EncodeMVCCPut([]byte(key), []byte(value), 0))
		},
		get: func(ctx context.Context, e sealEngine, key string) ([]byte, bool, error) {
			res, err := e.Lookup(ctx, service.MVCCGetQuery{Key: []byte(key)})
			if err != nil {
				return nil, false, err
			}
			return mvccValue(res)
		},
		scan: []func(ctx context.Context, e sealEngine, prefix string) (interface{}, error){
			func(ctx context.Context, e sealEngine, prefix string) (interface{}, error) {
				return e.Lookup(ctx, service.MVCCRangeQuery{Start: []byte(prefix), End: storage.PrefixEnd([]byte(prefix))})
			},
			func(ctx context.Context, e sealEngine, prefix string) (interface{}, error) {
				return e.Lookup(ctx, &statemachine.PrefixQuery{Prefix: []byte(prefix)})
			},
		},
	})
}

// mvccValue reads the value out of an MVCC get result.
func mvccValue(res interface{}) ([]byte, bool, error) {
	kvp, ok := res.(*service.KeyValue)
	if !ok {
		return nil, false, fmt.Errorf("MVCC get result %T; want *service.KeyValue", res)
	}
	if kvp == nil {
		return nil, false, nil
	}
	return kvp.Value, true, nil
}
