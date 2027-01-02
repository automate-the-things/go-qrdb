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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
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

// TestWatches_LostKey: a provider that no longer has a key of the watch, or
// has another one, is not reported as an unknown log or a refused checkpoint,
// and the record does not move. Any other failure keeps its type.
func TestWatches_LostKey(t *testing.T) {
	ctx := context.Background()
	log := vlogtest.NewLog(t, watchedOrigin, "a", "b", "c")
	outage := errors.New("provider unreachable")
	other, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, 1)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	for name, c := range map[string]struct {
		key  *vlog.SigningKey
		err  error
		lost bool
	}{
		"no key":      {nil, &vlog.KeyNotFoundError{Version: 1}, true},
		"bad key":     {&vlog.SigningKey{Version: 1, PKCS8: []byte("x")}, nil, true},
		"another key": {&other, nil, true},
		"outage":      {nil, outage, false},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			if _, err := newWatches(store).Create(ctx, "acme", log.Watch(vlog.WatchCosigner{Name: "node.example.com", Type: vlog.SignatureEd25519})); err != nil {
				t.Fatalf("Create: %v", err)
			}
			watches := vlog.NewWatches(store, vlog.NewSoftwareHeadSignerProvider(keyReader{c.key, c.err}), time.Now)
			_, err := watches.Cosign(ctx, "acme", log.Checkpoint(t, 3), 0, nil)
			if isA[*vlog.WatchKeyError](err) != c.lost || isA[*vlog.KeyNotFoundError](err) || isA[*vlog.InvalidSigningKeyError](err) || errors.Is(err, outage) == c.lost {
				t.Fatalf("Cosign = %v (%T), want a WatchKeyError: %t", err, err, c.lost)
			}
			if list, err := watches.List(ctx, "acme"); err != nil || len(list) != 1 || list[0].Signed {
				t.Fatalf("List = %+v, %v; want the watch with nothing signed", list, err)
			}
		})
	}
}

// keyReader answers every read with one key or error.
type keyReader struct {
	key *vlog.SigningKey
	err error
}

func (r keyReader) ReadSigningKey(context.Context, vlog.LogID, uint32) (*vlog.SigningKey, error) {
	return r.key, r.err
}

// TestWatches_CorruptRecord: a record that does not decode is a fault of the
// table, not a request the caller can correct.
func TestWatches_CorruptRecord(t *testing.T) {
	ctx := context.Background()
	log := vlogtest.NewLog(t, watchedOrigin, "a")
	store := kvstore.NewMemoryKVStore()
	watches := newWatches(store)
	if _, err := watches.Create(ctx, "acme", log.Watch(vlog.WatchCosigner{Name: "node.example.com"})); err != nil {
		t.Fatalf("Create: %v", err)
	}
	var key string
	if err := store.Scan(ctx, "", func(k string, _ []byte) error { key = k; return nil }); err != nil || key == "" {
		t.Fatalf("Scan = %q, %v; want the record", key, err)
	}
	for _, record := range []string{"{", `{"cosigners":[{"name":"node.example.com"}]}`} {
		if err := store.Put(ctx, key, []byte(record)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		_, err := watches.Cosign(ctx, "acme", log.Checkpoint(t, 1), 0, nil)
		if !isA[*vlog.CorruptTableError](err) || isA[*vlog.InvalidWatchError](err) {
			t.Fatalf("record %q = %v (%T), want CorruptTableError", record, err, err)
		}
	}
}

// TestWatches_UnreadableRecordIsNamedAndDeleted: a record that does not decode
// hides no other watch from a list, and is removed by the origin it is of or by
// the name the list gives it, by its own tenant only.
func TestWatches_UnreadableRecordIsNamedAndDeleted(t *testing.T) {
	ctx := context.Background()
	bad, good := vlogtest.NewLog(t, watchedOrigin), vlogtest.NewLog(t, "a.example.com")
	sum := sha256.Sum256([]byte(bad.Origin))
	record := hex.EncodeToString(sum[:])
	for name, tc := range map[string]struct{ raw, origin, remove string }{
		"not JSON, by its origin":    {"{", "", bad.Origin},
		"not JSON, by its record":    {"{", "", record},
		"no keys, by its origin":     {`{"origin":"` + bad.Origin + `","cosigners":[{"name":"n"}]}`, bad.Origin, bad.Origin},
		"another origin, by record":  {`{"origin":"a.example.com"}`, "", record},
		"no origin at all":           {`{}`, "", bad.Origin},
		"an entry of a list, stored": {`{"unreadable":{"record":"x","reason":"y"},"cosigners":[{}]}`, "", record},
	} {
		t.Run(name, func(t *testing.T) {
			store := kvstore.NewMemoryKVStore()
			watches := newWatches(store)
			for _, l := range []*vlogtest.Log{bad, good} {
				if _, err := watches.Create(ctx, "acme", l.Watch(vlog.WatchCosigner{Name: "node.example.com"})); err != nil {
					t.Fatalf("Create: %v", err)
				}
			}
			if err := store.Put(ctx, "__sys:vlog_watch/acme/"+record, []byte(tc.raw)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			list, err := watches.List(ctx, "acme")
			if err != nil || len(list) != 2 || list[1].Origin != good.Origin || list[1].Unreadable != nil {
				t.Fatalf("List = %+v, %v; want the unreadable record, then the other watch", list, err)
			}
			got := list[0].Unreadable
			if got == nil || got.Record != record || got.Origin != tc.origin || got.Reason == "" || list[0].Origin != "" {
				t.Fatalf("entry = %+v, %+v; want record %s of origin %q", list[0], got, record, tc.origin)
			}
			if err := watches.Delete(ctx, "globex", tc.remove); !isA[*vlog.WatchNotFoundError](err) {
				t.Fatalf("Delete by another tenant = %v, want WatchNotFoundError", err)
			}
			if err := watches.Delete(ctx, "acme", tc.remove); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if err := watches.Delete(ctx, "acme", tc.remove); !isA[*vlog.WatchNotFoundError](err) {
				t.Fatalf("second Delete = %v, want WatchNotFoundError", err)
			}
			if list, err = watches.List(ctx, "acme"); err != nil || len(list) != 1 || list[0].Origin != good.Origin {
				t.Fatalf("List after Delete = %+v, %v; want the other watch only", list, err)
			}
		})
	}
}

// TestParseAddCheckpoint reads the example form of c2sp.org/tlog-witness; the
// checkpoint, which has an empty line of its own, is kept byte for byte.
func TestParseAddCheckpoint(t *testing.T) {
	const checkpoint = "example.com/log\n9\nroot\n\n\u2014 key sig\n"
	hash := bytes.Repeat([]byte{0xff}, 32)
	line := base64.StdEncoding.EncodeToString(hash) + "\n"
	for body, want := range map[string]struct {
		old    uint64
		hashes [][]byte
	}{
		"old 0\n\n":                    {0, nil},
		"old 18446744073709551615\n\n": {1<<64 - 1, nil},
		"old 7\n" + line + line + "\n": {7, [][]byte{hash, hash}},
	} {
		old, hashes, note, err := vlog.ParseAddCheckpoint([]byte(body + checkpoint))
		if err != nil || old != want.old || !reflect.DeepEqual(hashes, want.hashes) || string(note) != checkpoint {
			t.Errorf("ParseAddCheckpoint(%q) = %d, %x, %q, %v", body, old, hashes, note, err)
		}
	}
	for _, body := range []string{"", "\n\n", "old 1\n", "old 01\n\n", "old -1\n\n", "new 1\n\n", "old 1\nAA==\n\n"} {
		if _, _, _, err := vlog.ParseAddCheckpoint([]byte(body)); !isA[*vlog.InvalidCosignRequestError](err) {
			t.Errorf("ParseAddCheckpoint(%q) = %v, want InvalidCosignRequestError", body, err)
		}
	}
}

func isA[E error](err error) bool {
	var e E
	return errors.As(err, &e)
}
