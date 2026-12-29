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

//go:build qrdb_vlog

package vlog_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/transparency-dev/merkle/rfc6962"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
)

const watchedOrigin = "log.example.com/2026"

func newWatches(store vlog.WatchStore) *vlog.Watches {
	return vlog.NewWatches(store, vlog.NewSoftwareHeadSignerProvider(vlog.WatchKeyReader(store)),
		func() time.Time { return time.Unix(1765584000, 0) })
}

// TestWatches_CosignsWithEachKeyType grows a log watched with an Ed25519 and
// an ML-DSA-44 key from the empty tree, and verifies both lines each time.
func TestWatches_CosignsWithEachKeyType(t *testing.T) {
	ctx := context.Background()
	watches := newWatches(kvstore.NewMemoryKVStore())
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c", "d", "e")
	w, err := watches.Create(ctx, "acme", log.Watch(
		vlog.WatchCosigner{Name: "node.example.com/pq"},
		vlog.WatchCosigner{Name: "node.example.com/ed", Type: vlog.SignatureEd25519},
	))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if w.Cosigners[0].Type != "ml-dsa-44" || w.Signed {
		t.Fatalf("created %+v, want an ml-dsa-44 key by default and nothing signed", w)
	}
	last := uint64(0)
	for _, size := range []uint64{0, 2, 2, 5} {
		var hashes [][]byte
		if last > 0 {
			hashes = log.Consistency(t, last, size)
		}
		note := log.Checkpoint(t, size)
		lines, err := watches.Cosign(ctx, "acme", note, last, hashes)
		if err != nil {
			t.Fatalf("Cosign %d from %d: %v", size, last, err)
		}
		vlogtest.VerifyCosigned(t, *w, note, lines)
		last = size
	}
	list, err := watches.List(ctx, "acme")
	if err != nil || len(list) != 1 || !list[0].Signed || list[0].Size != 5 {
		t.Fatalf("List = %+v, %v; want the watch at size 5", list, err)
	}
}

// TestWatches_CreateListDelete keeps the watches of two tenants apart, and
// gives a watch created again new keys.
func TestWatches_CreateListDelete(t *testing.T) {
	ctx := context.Background()
	watches := newWatches(kvstore.NewMemoryKVStore())
	node := vlog.WatchCosigner{Name: "node.example.com"}
	b, a := vlogtest.NewLog(t, "b.example.com"), vlogtest.NewLog(t, "a.example.com")
	var first *vlog.Watch
	for _, l := range []*vlogtest.Log{b, a} {
		w, err := watches.Create(ctx, "acme", l.Watch(node))
		if err != nil {
			t.Fatalf("Create %s: %v", l.Origin, err)
		}
		first = w
	}
	var exists *vlog.WatchExistsError
	if _, err := watches.Create(ctx, "acme", a.Watch(node)); !errors.As(err, &exists) {
		t.Fatalf("second Create = %v, want WatchExistsError", err)
	}
	list, err := watches.List(ctx, "acme")
	if err != nil || len(list) != 2 || !reflect.DeepEqual(list[0], *first) || list[1].Origin != b.Origin {
		t.Fatalf("List = %+v, %v; want a then b", list, err)
	}
	if other, err := watches.List(ctx, "acm"); err != nil || len(other) != 0 {
		t.Fatalf("List of another tenant = %+v, %v; want none", other, err)
	}
	var absent *vlog.WatchNotFoundError
	if err := watches.Delete(ctx, "acm", a.Origin); !errors.As(err, &absent) {
		t.Fatalf("Delete by another tenant = %v, want WatchNotFoundError", err)
	}
	if err := watches.Delete(ctx, "acme", a.Origin); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := watches.Cosign(ctx, "acme", a.Checkpoint(t, 0), 0, nil); !errors.As(err, &absent) {
		t.Fatalf("Cosign after Delete = %v, want WatchNotFoundError", err)
	}
	again, err := watches.Create(ctx, "acme", a.Watch(node))
	if err != nil {
		t.Fatalf("Create again: %v", err)
	}
	if bytes.Equal(again.Cosigners[0].PublicKey, first.Cosigners[0].PublicKey) {
		t.Fatal("a watch created again has its earlier key")
	}
}

// TestWatches_CreateRefusals names each watch Create does not take.
func TestWatches_CreateRefusals(t *testing.T) {
	node := vlog.WatchCosigner{Name: "node.example.com"}
	for name, change := range map[string]func(*vlog.Watch){
		"no origin":              func(w *vlog.Watch) { w.Origin = "" },
		"origin of two lines":    func(w *vlog.Watch) { w.Origin = "a\nb" },
		"no log key name":        func(w *vlog.Watch) { w.LogKeyName = "" },
		"no log key":             func(w *vlog.Watch) { w.LogKeys = nil },
		"log key that is no key": func(w *vlog.Watch) { w.LogKeys = [][]byte{[]byte("key")} },
		"no cosigner":            func(w *vlog.Watch) { w.Cosigners = nil },
		"cosigner without name":  func(w *vlog.Watch) { w.Cosigners = []vlog.WatchCosigner{{}} },
		"cosigner twice":         func(w *vlog.Watch) { w.Cosigners = []vlog.WatchCosigner{node, node} },
		"cosigner named as the log's key": func(w *vlog.Watch) {
			w.Cosigners = []vlog.WatchCosigner{{Name: vlogtest.LogKeyName}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			w := vlogtest.NewLog(t, watchedOrigin).Watch(node)
			change(&w)
			var invalid *vlog.InvalidWatchError
			if _, err := newWatches(store).Create(context.Background(), "acme", w); !errors.As(err, &invalid) {
				t.Fatalf("Create = %v, want InvalidWatchError", err)
			}
		})
	}
	w := vlogtest.NewLog(t, watchedOrigin).Watch(vlog.WatchCosigner{Name: "n", Type: vlog.SignatureECDSAP256SHA256})
	var unsupported *vlog.UnsupportedKeyTypeError
	if _, err := newWatches(kvstore.NewMemoryKVStore()).Create(context.Background(), "acme", w); !errors.As(err, &unsupported) {
		t.Fatalf("Create with an ECDSA cosigner = %v, want UnsupportedKeyTypeError", err)
	}
}

// TestWatches_CosignRefusals names each request Cosign answers no line to,
// and shows that none changes the record.
func TestWatches_CosignRefusals(t *testing.T) {
	ctx := context.Background()
	store := kvstore.NewMemoryKVStore()
	watches := newWatches(store)
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c", "d")
	fork := log.WithEntries("a", "x", "c", "d")
	stranger := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c", "d")
	if _, err := watches.Create(ctx, "acme", log.Watch(vlog.WatchCosigner{Name: "node.example.com"})); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := watches.Cosign(ctx, "acme", log.CheckpointOf(t, 0, rfc6962.DefaultHasher.HashLeaf(nil)), 0, nil); !isA[*vlog.CheckpointNotExtendingError](err) {
		t.Fatalf("empty tree with another root = %v, want CheckpointNotExtendingError", err)
	}
	if _, err := watches.Cosign(ctx, "acme", log.Checkpoint(t, 3), 0, nil); err != nil {
		t.Fatalf("Cosign: %v", err)
	}
	before, err := watches.List(ctx, "acme")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	proof := log.Consistency(t, 3, 4)
	for name, c := range map[string]struct {
		note  []byte
		old   uint64
		proof [][]byte
		is    func(error) bool
	}{
		"no checkpoint":         {[]byte("hello"), 3, nil, isA[*vlog.InvalidCosignRequestError]},
		"root of 31 bytes":      {log.CheckpointOf(t, 4, make([]byte, 31)), 3, proof, isA[*vlog.InvalidCosignRequestError]},
		"64 hashes":             {log.Checkpoint(t, 4), 3, make([][]byte, 64), isA[*vlog.InvalidCosignRequestError]},
		"old above new":         {log.Checkpoint(t, 4), 5, nil, isA[*vlog.InvalidCosignRequestError]},
		"another log's key":     {stranger.Checkpoint(t, 4), 3, proof, isA[*vlog.UntrustedCheckpointError]},
		"stale size":            {log.Checkpoint(t, 4), 2, log.Consistency(t, 2, 4), isA[*vlog.StaleCheckpointError]},
		"no proof":              {log.Checkpoint(t, 4), 3, nil, isA[*vlog.CheckpointNotExtendingError]},
		"fork":                  {fork.Checkpoint(t, 4), 3, fork.Consistency(t, 3, 4), isA[*vlog.CheckpointNotExtendingError]},
		"fork of the same size": {fork.Checkpoint(t, 3), 3, nil, isA[*vlog.CheckpointNotExtendingError]},
	} {
		t.Run(name, func(t *testing.T) {
			lines, err := watches.Cosign(ctx, "acme", c.note, c.old, c.proof)
			if !c.is(err) || lines != nil {
				t.Fatalf("Cosign = %q, %v (%T)", lines, err, err)
			}
		})
	}
	var stale *vlog.StaleCheckpointError
	if _, err := watches.Cosign(ctx, "acme", log.Checkpoint(t, 4), 0, nil); !errors.As(err, &stale) || stale.Size != 3 {
		t.Fatalf("stale size = %v, want the size 3", err)
	}
	if after, err := watches.List(ctx, "acme"); err != nil || !reflect.DeepEqual(after, before) {
		t.Fatalf("record after the refusals = %+v, %v; want %+v", after, err, before)
	}
}

func isA[E error](err error) bool {
	var e E
	return errors.As(err, &e)
}
