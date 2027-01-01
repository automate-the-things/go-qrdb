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

package engine

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// indexedCmd is cmd in the indexed write form.
func indexedCmd(t *testing.T, cmd []byte) []byte {
	t.Helper()
	form, err := protocol.EncodeIndexedWrite(cmd)
	if err != nil {
		t.Fatalf("EncodeIndexedWrite: %v", err)
	}
	return form
}

// storageContents reads every key of stg, so a comparison covers records,
// history, index entries, lease bindings and revisions at once.
func storageContents(t *testing.T, stg storage.Storage) map[string]string {
	t.Helper()
	iter := stg.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = iter.Close() }()
	out := make(map[string]string)
	for ok := iter.SeekToFirst(); ok && iter.Valid(); ok = iter.Next() {
		out[string(iter.Key())] = string(iter.Value())
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iterate storage: %v", err)
	}
	return out
}

// wantConflict fails unless res is the refusal of a unique conflict.
func wantConflict(t *testing.T, res sm.Result) {
	t.Helper()
	if msg, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorConflict {
		t.Fatalf("result = %+v (%q, kind %v, refused %v), want a conflict refusal", res, msg, kind, ok)
	}
}

// indexedMVCC is an MVCC engine with a unique index over "name", one lease,
// and two records: "a" holds alice under the lease, "b" holds bob.
type indexedMVCC struct {
	eng   *MVCCEngine
	stg   *memory.MemoryStorage
	lr    *lease.Lessor
	lease int64
	next  uint64
}

func newIndexedMVCC(t *testing.T) *indexedMVCC {
	t.Helper()
	lr := lease.NewLessor()
	eng, stg := newMVCCEngine(t, WithMVCCLessor(lr))
	t.Cleanup(func() { _ = stg.Close() })
	t.Cleanup(func() { _ = eng.Close(context.Background()) })
	m := &indexedMVCC{eng: eng, stg: stg, lr: lr}
	m.seed(t, mustEncode(protocol.EncodeIndexCreateOpts("by_name", "name", protocol.IndexCreateOptions{Unique: true})))
	m.lease = int64(m.seed(t, mustEncode(protocol.EncodeLeaseGrant(60))).Value)
	m.seed(t, mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte(`{"name":"alice"}`), m.lease)))
	m.seed(t, mustEncode(protocol.EncodeMVCCPut([]byte("b"), []byte(`{"name":"bob"}`), 0)))
	return m
}

// seed applies cmd, which must not be refused.
func (m *indexedMVCC) seed(t *testing.T, cmd []byte) sm.Result {
	t.Helper()
	res, _ := m.apply(t, cmd)
	if msg, refused := protocol.DecodeAppError(res.Data); refused {
		t.Fatalf("command refused: %s", msg)
	}
	return res
}

// apply applies cmd the way Update does and returns the notifications too.
func (m *indexedMVCC) apply(t *testing.T, cmd []byte) (sm.Result, []Notification) {
	t.Helper()
	m.next++
	batch := m.stg.Batch()
	defer func() { _ = batch.Close() }()
	results := make([]sm.Result, 1)
	notifs, _, err := m.eng.UpdateEntries(batch, []sm.Entry{{Index: m.next, Cmd: cmd}}, results)
	if err != nil {
		t.Fatalf("UpdateEntries: %v", err)
	}
	if err := m.eng.commitBatch(batch, m.eng.Store().CurrentRevision()); err != nil {
		t.Fatalf("commitBatch: %v", err)
	}
	return results[0], notifs
}

// The form gives what the inner command alone gives over a JSON object: the
// result, the revision, the lease binding, the notification and every stored
// byte. A refusal, a lost guard and a unique conflict change nothing.
func TestMVCCEngine_IndexedWriteAppliesAsTheInnerCommand(t *testing.T) {
	const leased, unleased = true, false
	put := func(key, value string, withLease bool) func(int64) []byte {
		return func(id int64) []byte {
			if !withLease {
				id = 0
			}
			return mustEncode(protocol.EncodeMVCCPut([]byte(key), []byte(value), id))
		}
	}
	putIfAbsent := func(key, value string, withLease bool) func(int64) []byte {
		return func(id int64) []byte {
			if !withLease {
				id = 0
			}
			return mustEncode(protocol.EncodeMVCCPutIfAbsent([]byte(key), []byte(value), id))
		}
	}
	fixed := func(cmd []byte) func(int64) []byte { return func(int64) []byte { return cmd } }
	swap := func(key, expected, next string) func(int64) []byte {
		return fixed(mustEncode(protocol.EncodeCompareAndSwap([]byte(key), []byte(expected), []byte(next))))
	}

	cases := map[string]struct {
		cmd       func(leaseID int64) []byte
		key       string
		applied   bool // the write changes storage and notifies
		conflict  bool
		wantLease bool // key is bound to the lease afterwards
	}{
		"kv put of a new key":                   {cmd: fixed(mustEncode(kv.EncodePut([]byte("n"), []byte(`{"name":"nina"}`)))), key: "n", applied: true},
		"kv put over a leased key":              {cmd: fixed(mustEncode(kv.EncodePut([]byte("a"), []byte(`{"name":"anna"}`)))), key: "a", applied: true},
		"kv put of a taken name":                {cmd: fixed(mustEncode(kv.EncodePut([]byte("a"), []byte(`{"name":"bob"}`)))), key: "a", conflict: true, wantLease: true},
		"put under a lease":                     {cmd: put("b", `{"name":"bert"}`, leased), key: "b", applied: true, wantLease: true},
		"put that drops the lease":              {cmd: put("a", `{"name":"alice"}`, unleased), key: "a", applied: true},
		"put of a taken name":                   {cmd: put("n", `{"name":"alice"}`, leased), key: "n", conflict: true},
		"put if absent of a new key":            {cmd: putIfAbsent("n", `{"name":"nina"}`, leased), key: "n", applied: true, wantLease: true},
		"put if absent of a taken name":         {cmd: putIfAbsent("n", `{"name":"bob"}`, leased), key: "n", conflict: true},
		"put if absent, key and name are taken": {cmd: putIfAbsent("b", `{"name":"alice"}`, leased), key: "b"},
		"swap":                                  {cmd: swap("a", `{"name":"alice"}`, `{"name":"anna"}`), key: "a", applied: true, wantLease: true},
		"swap to a taken name":                  {cmd: swap("a", `{"name":"alice"}`, `{"name":"bob"}`), key: "a", conflict: true, wantLease: true},
		"lost swap to a taken name":             {cmd: swap("a", `{"name":"other"}`, `{"name":"bob"}`), key: "a", wantLease: true},
		"delete":                                {cmd: fixed(mustEncode(protocol.EncodeMVCCDelete([]byte("a")))), key: "a", applied: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			alone, form := newIndexedMVCC(t), newIndexedMVCC(t)
			before := storageContents(t, form.stg)

			wantRes, wantNotifs := alone.apply(t, c.cmd(alone.lease))
			res, notifs := form.apply(t, indexedCmd(t, c.cmd(form.lease)))

			if !reflect.DeepEqual(res, wantRes) {
				t.Fatalf("result = %+v, want the inner command's %+v", res, wantRes)
			}
			if !reflect.DeepEqual(notifs, wantNotifs) {
				t.Fatalf("notifications = %+v, want the inner command's %+v", notifs, wantNotifs)
			}
			if got, want := form.eng.Store().CurrentRevision(), alone.eng.Store().CurrentRevision(); got != want {
				t.Fatalf("revision = %d, want %d", got, want)
			}
			after := storageContents(t, form.stg)
			if !maps.Equal(after, storageContents(t, alone.stg)) {
				t.Fatal("storage differs from what the inner command alone leaves")
			}
			if changed := !maps.Equal(after, before); changed != c.applied || (len(notifs) == 1) != c.applied {
				t.Fatalf("storage changed = %v with %d notifications, want applied = %v", changed, len(notifs), c.applied)
			}
			if c.conflict {
				wantConflict(t, res)
			}
			wantLease := int64(lease.NoLease)
			if c.wantLease {
				wantLease = form.lease
			}
			if got := form.lr.LeaseOf([]byte(c.key)); got != wantLease {
				t.Fatalf("%q bound to lease %d, want %d", c.key, got, wantLease)
			}
		})
	}
}

// nonObjects are values that give the index over "name" no term.
var nonObjects = map[string]string{
	"plain text":           "gone",
	"an empty value":       "",
	"a JSON array":         `["alice"]`,
	"an object without it": `{"other":"alice"}`,
}

// A value that gives the index no term still releases the entries of the
// value it replaces, so the name is free for another key.
func TestMVCCEngine_IndexedWriteNonObjectReleasesEntries(t *testing.T) {
	writes := map[string]func(m *indexedMVCC, value string) []byte{
		"kv put": func(_ *indexedMVCC, value string) []byte {
			return mustEncode(kv.EncodePut([]byte("a"), []byte(value)))
		},
		"put": func(_ *indexedMVCC, value string) []byte {
			return mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte(value), 0))
		},
		"leased put": func(m *indexedMVCC, value string) []byte {
			return mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte(value), m.lease))
		},
		"swap": func(_ *indexedMVCC, value string) []byte {
			return mustEncode(protocol.EncodeCompareAndSwap([]byte("a"), []byte(`{"name":"alice"}`), []byte(value)))
		},
	}
	for name, write := range writes {
		for valueName, value := range nonObjects {
			t.Run(name+" of "+valueName, func(t *testing.T) {
				m := newIndexedMVCC(t)
				m.seed(t, indexedCmd(t, write(m, value)))

				got, err := m.eng.Store().Get([]byte("a"))
				if err != nil || string(got.Value) != value {
					t.Fatalf("Get(a) = %+v, %v; want value %q", got, err, value)
				}
				if keys := lookupKeys(t, m.eng, "by_name", "alice"); len(keys) != 0 {
					t.Fatalf("alice still finds %q", keys)
				}
				m.seed(t, indexedCmd(t, mustEncode(protocol.EncodeMVCCPut([]byte("c"), []byte(`{"name":"alice"}`), 0))))
				if keys := lookupKeys(t, m.eng, "by_name", "alice"); !slices.Equal(keys, []string{"c"}) {
					t.Fatalf("alice finds %q, want [c]", keys)
				}
			})
		}
	}
}

// A guard goes around the form: a refused guard changes nothing, a held one
// applies the form with its index rule.
func TestMVCCEngine_IndexedWriteUnderAGuard(t *testing.T) {
	m := newIndexedMVCC(t)
	form := indexedCmd(t, mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte("gone"), m.lease)))

	before := storageContents(t, m.stg)
	res, notifs := m.apply(t, guardedEntryFor(t, 0, "b", form).Cmd)
	if key, refused := protocol.DecodeGuardRefusal(res.Data); !refused || string(key) != "b" {
		t.Fatalf("result = %+v, want a guard refusal naming b", res)
	}
	if len(notifs) != 0 || !maps.Equal(storageContents(t, m.stg), before) {
		t.Fatal("a refused guard changed the store")
	}

	m.seed(t, guardedEntryFor(t, 0, "fence", form).Cmd)
	if keys := lookupKeys(t, m.eng, "by_name", "alice"); len(keys) != 0 {
		t.Fatalf("alice still finds %q", keys)
	}
	if got := m.lr.LeaseOf([]byte("a")); got != m.lease {
		t.Fatalf("a bound to lease %d, want %d", got, m.lease)
	}

	for _, cmd := range [][]byte{form, guardedEntryFor(t, 0, "fence", form).Cmd} {
		if commandRequiresExclusiveApply(cmd[0], cmd[1:]) {
			t.Fatalf("opcode %d of an indexed write asks for an exclusive apply", cmd[0])
		}
	}
}

// A form that does not decode, and a read that fails, stop the apply: neither
// may be answered as an absent record or as a refusal.
func TestEngines_IndexedWriteFaultsStopTheApply(t *testing.T) {
	ctx := context.Background()
	malformed := []byte{protocol.OpIndexedWrite, protocol.OpIndexDrop, 0}
	swap := indexedCmd(t, mustEncode(protocol.EncodeCompareAndSwap([]byte("k"), []byte("v"), []byte("w"))))
	kvPut := indexedCmd(t, mustEncode(kv.EncodePut([]byte("k"), []byte("w"))))
	mvccPut := indexedCmd(t, mustEncode(protocol.EncodeMVCCPut([]byte("k"), []byte("w"), 0)))

	kvStg := &readFaultStorage{Storage: memory.NewStorage(), failKey: "k"}
	defer func() { _ = kvStg.Close() }()
	kvEng := NewKVEngine(kvStg)
	applyKVEntries(t, kvEng, []sm.Entry{indexCreateEntry(t, 1, "by_name", "name", protocol.IndexCreateOptions{})})

	mvccStg := &mvccReadFaultStorage{Storage: memory.NewStorage()}
	defer func() { _ = mvccStg.Close() }()
	mvccEng, err := NewMVCCEngine(mvccStg)
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	defer func() { _ = mvccEng.Close(ctx) }()

	var invalid *protocol.InvalidCommandError
	for name, eng := range map[string]valueTypeEngine{"kv": kvEng, "mvcc": mvccEng} {
		if uerr := eng.Update(ctx, []sm.Entry{{Index: 2, Cmd: malformed}}, make([]sm.Result, 1)); !errors.As(uerr, &invalid) {
			t.Fatalf("%s: Update of a malformed form = %v, want *protocol.InvalidCommandError", name, uerr)
		}
	}
	for name, cmd := range map[string][]byte{"put": kvPut, "swap": swap} {
		if uerr := kvEng.Update(ctx, []sm.Entry{{Index: 3, Cmd: cmd}}, make([]sm.Result, 1)); !errors.Is(uerr, errReadFault) {
			t.Fatalf("kv %s: Update = %v, want the read fault", name, uerr)
		}
	}
	for name, cmd := range map[string][]byte{"kv put": kvPut, "put": mvccPut, "swap": swap} {
		mvccStg.armed = true
		uerr := mvccEng.Update(ctx, []sm.Entry{{Index: 3, Cmd: cmd}}, make([]sm.Result, 1))
		mvccStg.armed = false
		if !errors.Is(uerr, errMVCCReadFault) {
			t.Fatalf("mvcc %s: Update = %v, want the read fault", name, uerr)
		}
	}
}

// compoundName is the compound index newCompoundKVEngine registers.
const compoundName = "sessions.UserID_DeviceID"

// newCompoundKVEngine is a KV engine with no single-field index and no watch
// hub, only a unique compound index over (user_id, device_id), holding
// "sessions/1" = (u, d).
func newCompoundKVEngine(t *testing.T) (*KVEngine, *memory.MemoryStorage) {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	eng := NewKVEngine(stg)
	if err := eng.RegisterEntityType("sessions", []EntityIndex{
		{FieldNames: []string{"UserID", "DeviceID"}, JSONFieldNames: []string{"user_id", "device_id"}, Unique: true},
	}); err != nil {
		t.Fatalf("RegisterEntityType: %v", err)
	}
	applyKVEntries(t, eng, []sm.Entry{kvPutEntry(1, "sessions/1", compoundValue)})
	return eng, stg
}

const compoundValue = `{"user_id":"u","device_id":"d"}`

func compoundKeys(t *testing.T, eng *KVEngine) []string {
	t.Helper()
	got, err := eng.Lookup(context.Background(), index.CompoundIndexQueryRequest{
		IndexName: compoundName, Values: [][]byte{[]byte("u"), []byte("d")}})
	if err != nil {
		t.Fatalf("compound lookup: %v", err)
	}
	keys := make([]string, 0)
	for _, k := range got.([][]byte) {
		keys = append(keys, string(k))
	}
	return keys
}

// The KV engine releases the old entries of its single-field and its compound
// indexes alike, and refuses a unique conflict of either with nothing written.
func TestKVEngine_IndexedWriteNonObjectReleasesEntries(t *testing.T) {
	put := func(key, _, value string) []byte { return mustEncode(kv.EncodePut([]byte(key), []byte(value))) }
	swap := func(key, old, value string) []byte {
		return mustEncode(protocol.EncodeCompareAndSwap([]byte(key), []byte(old), []byte(value)))
	}
	for name, write := range map[string]func(key, old, value string) []byte{"put": put, "swap": swap} {
		for valueName, value := range nonObjects {
			t.Run("single, "+name+" of "+valueName, func(t *testing.T) {
				eng := NewKVEngine(memory.NewStorage())
				res := applyKVEntries(t, eng, []sm.Entry{
					indexCreateEntry(t, 1, "by_name", "name", protocol.IndexCreateOptions{Unique: true}),
					kvPutEntry(2, "a", `{"name":"alice"}`),
					{Index: 3, Cmd: indexedCmd(t, write("a", `{"name":"alice"}`, value))},
				})
				if msg, refused := protocol.DecodeAppError(res[2].Data); refused {
					t.Fatalf("write refused: %s", msg)
				}
				if keys := lookupKeys(t, eng, "by_name", "alice"); len(keys) != 0 {
					t.Fatalf("alice still finds %q", keys)
				}
			})
			t.Run("compound, "+name+" of "+valueName, func(t *testing.T) {
				eng, _ := newCompoundKVEngine(t)
				applyKVEntries(t, eng, []sm.Entry{{Index: 2, Cmd: indexedCmd(t, write("sessions/1", compoundValue, value))}})
				if keys := compoundKeys(t, eng); len(keys) != 0 {
					t.Fatalf("the tuple still finds %q", keys)
				}
			})
		}
		t.Run("single conflict, "+name, func(t *testing.T) {
			stg := memory.NewStorage()
			eng := NewKVEngine(stg)
			applyKVEntries(t, eng, []sm.Entry{
				indexCreateEntry(t, 1, "by_name", "name", protocol.IndexCreateOptions{Unique: true}),
				kvPutEntry(2, "a", `{"name":"alice"}`),
				kvPutEntry(3, "b", `{"name":"bob"}`),
			})
			before := storageContents(t, stg)
			res := applyKVEntries(t, eng, []sm.Entry{{Index: 4, Cmd: indexedCmd(t, write("b", `{"name":"bob"}`, `{"name":"alice"}`))}})
			wantConflict(t, res[0])
			if !maps.Equal(storageContents(t, stg), before) {
				t.Fatal("a refused write changed the store")
			}
		})
		t.Run("compound conflict, "+name, func(t *testing.T) {
			eng, stg := newCompoundKVEngine(t)
			applyKVEntries(t, eng, []sm.Entry{kvPutEntry(2, "sessions/2", "old")})
			before := storageContents(t, stg)
			res := applyKVEntries(t, eng, []sm.Entry{{Index: 3, Cmd: indexedCmd(t, write("sessions/2", "old", compoundValue))}})
			wantConflict(t, res[0])
			if !maps.Equal(storageContents(t, stg), before) {
				t.Fatal("a refused write changed the store")
			}
		})
	}
	t.Run("a lost swap is answered before the unique check", func(t *testing.T) {
		eng, _ := newCompoundKVEngine(t)
		res := applyKVEntries(t, eng, []sm.Entry{
			kvPutEntry(2, "sessions/2", "old"),
			{Index: 3, Cmd: indexedCmd(t, swap("sessions/2", "other", compoundValue))},
		})
		if res[1].Value != protocol.ResultNotSwapped || len(res[1].Data) != 0 {
			t.Fatalf("result = %+v, want ResultNotSwapped", res[1])
		}
	})
}

// Over a JSON object the KV engine gives what the inner command alone gives,
// its watch event included.
func TestKVEngine_IndexedWriteAppliesAsTheInnerCommand(t *testing.T) {
	for name, cmd := range map[string][]byte{
		"put":       mustEncode(kv.EncodePut([]byte("a"), []byte(`{"name":"anna"}`))),
		"swap":      mustEncode(protocol.EncodeCompareAndSwap([]byte("a"), []byte(`{"name":"alice"}`), []byte(`{"name":"anna"}`))),
		"lost swap": mustEncode(protocol.EncodeCompareAndSwap([]byte("a"), []byte("other"), []byte(`{"name":"anna"}`))),
	} {
		t.Run(name, func(t *testing.T) {
			run := func(cmd []byte) (sm.Result, map[string]string, bool) {
				stg := memory.NewStorage()
				defer func() { _ = stg.Close() }()
				hub := watch.NewHub()
				defer hub.Close()
				eng := NewKVEngine(stg, WithKVWatchHub(hub))
				applyKVEntries(t, eng, []sm.Entry{
					indexCreateEntry(t, 1, "by_name", "name", protocol.IndexCreateOptions{Unique: true}),
					kvPutEntry(2, "a", `{"name":"alice"}`),
				})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				w, err := hub.Watch(ctx, "a")
				if err != nil {
					t.Fatalf("Watch: %v", err)
				}
				res := applyKVEntries(t, eng, []sm.Entry{{Index: 3, Cmd: cmd}})
				// The marker put bounds the wait for an event that must not come.
				applyKVEntries(t, eng, []sm.Entry{kvPutEntry(4, "a", "marker")})
				select {
				case resp := <-w.Events():
					if len(resp.Events) == 0 || resp.Events[0].Kv == nil {
						t.Fatalf("watch response = %+v, want an event", resp)
					}
					return res[0], storageContents(t, stg), string(resp.Events[0].Kv.Value) == `{"name":"anna"}`
				case <-time.After(10 * time.Second):
					t.Fatal("no watch event")
				}
				return sm.Result{}, nil, false
			}
			wantRes, wantStore, wantEvent := run(cmd)
			res, store, event := run(indexedCmd(t, cmd))
			if !reflect.DeepEqual(res, wantRes) || !maps.Equal(store, wantStore) || event != wantEvent {
				t.Fatalf("result %+v, event %v; want the inner command's %+v, event %v, and its storage", res, event, wantRes, wantEvent)
			}
			if event != (name != "lost swap") {
				t.Fatalf("event = %v for %s", event, name)
			}
		})
	}
}

// The KV engine keeps no revisions or leases, so it refuses the MVCC commands;
// the form does not let them through.
func TestKVEngine_IndexedWriteOfAnMVCCCommandRefused(t *testing.T) {
	for name, cmd := range map[string][]byte{
		"put":           mustEncode(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 0)),
		"put if absent": mustEncode(protocol.EncodeMVCCPutIfAbsent([]byte("k"), []byte("v"), 0)),
		"delete":        mustEncode(protocol.EncodeMVCCDelete([]byte("k"))),
	} {
		t.Run(name, func(t *testing.T) {
			stg := memory.NewStorage()
			defer func() { _ = stg.Close() }()
			res := applyKVEntries(t, NewKVEngine(stg), []sm.Entry{{Index: 1, Cmd: cmd}, {Index: 2, Cmd: indexedCmd(t, cmd)}})
			if _, kind, ok := protocol.DecodeAppErrorKind(res[1].Data); !ok || kind != protocol.AppErrorCapability {
				t.Fatalf("result = %+v (kind %v, refused %v), want a capability refusal", res[1], kind, ok)
			}
			if !reflect.DeepEqual(res[1], res[0]) {
				t.Fatalf("result = %+v, want the refusal of the command alone %+v", res[1], res[0])
			}
			if got := storageContents(t, stg); len(got) != 0 {
				t.Fatalf("a refused command wrote %d keys", len(got))
			}
		})
	}
}

// A log written before the form must replay as it applied: a plain write of a
// value that is no JSON object keeps the old entries on both engines.
func TestEngines_WriteWithoutTheFormUnchanged(t *testing.T) {
	kvPut := mustEncode(kv.EncodePut([]byte("a"), []byte("gone")))
	swap := mustEncode(protocol.EncodeCompareAndSwap([]byte("a"), []byte(`{"name":"alice"}`), []byte("gone")))
	for name, cmd := range map[string][]byte{
		"kv put": kvPut,
		"swap":   swap,
		"put":    mustEncode(protocol.EncodeMVCCPut([]byte("a"), []byte("gone"), 0)),
	} {
		t.Run("mvcc "+name, func(t *testing.T) {
			m := newIndexedMVCC(t)
			m.seed(t, cmd)
			if keys := lookupKeys(t, m.eng, "by_name", "alice"); !slices.Equal(keys, []string{"a"}) {
				t.Fatalf("alice finds %q, want the kept entry [a]", keys)
			}
		})
	}
	for name, cmd := range map[string][]byte{"put": kvPut, "swap": swap} {
		t.Run("kv "+name, func(t *testing.T) {
			eng := NewKVEngine(memory.NewStorage())
			applyKVEntries(t, eng, []sm.Entry{
				indexCreateEntry(t, 1, "by_name", "name", protocol.IndexCreateOptions{Unique: true}),
				kvPutEntry(2, "a", `{"name":"alice"}`),
				{Index: 3, Cmd: cmd},
			})
			if keys := lookupKeys(t, eng, "by_name", "alice"); !slices.Equal(keys, []string{"a"}) {
				t.Fatalf("alice finds %q, want the kept entry [a]", keys)
			}
		})
	}
	for name, cmd := range map[string][]byte{
		"put":  mustEncode(kv.EncodePut([]byte("sessions/1"), []byte("gone"))),
		"swap": mustEncode(protocol.EncodeCompareAndSwap([]byte("sessions/1"), []byte(compoundValue), []byte("gone"))),
	} {
		t.Run("kv compound "+name, func(t *testing.T) {
			eng, _ := newCompoundKVEngine(t)
			applyKVEntries(t, eng, []sm.Entry{{Index: 2, Cmd: cmd}})
			if keys := compoundKeys(t, eng); !slices.Equal(keys, []string{"sessions/1"}) {
				t.Fatalf("the tuple finds %q, want the kept entry [sessions/1]", keys)
			}
		})
	}
}
