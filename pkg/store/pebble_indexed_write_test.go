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

package store

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs/errorfs"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// indexedForm is cmd in the indexed write form.
func indexedForm(cmd []byte) []byte { return mustEncode(protocol.EncodeIndexedWrite(cmd)) }

func kvPut(key, value string) []byte { return putCmd(key, value) }

func mvccPut(key, value string, leaseID int64) []byte {
	return mustEncode(protocol.EncodeMVCCPut([]byte(key), []byte(value), leaseID))
}

func mvccPutIfAbsent(key, value string, leaseID int64) []byte {
	return mustEncode(protocol.EncodeMVCCPutIfAbsent([]byte(key), []byte(value), leaseID))
}

func swapCmd(key, expected, next string) []byte {
	return mustEncode(protocol.EncodeCompareAndSwap([]byte(key), []byte(expected), []byte(next)))
}

func mvccDelete(key string) []byte { return mustEncode(protocol.EncodeMVCCDelete([]byte(key))) }

const (
	alice = `{"name":"alice"}`
	anna  = `{"name":"anna"}`
	bob   = `{"name":"bob"}`
	nina  = `{"name":"nina"}`
)

// indexedSeed gives a state machine a unique index over "name" and two
// records: "a" holds alice, "b" holds bob.
func indexedSeed() [][]byte {
	return [][]byte{
		createCmd("by_name", "name", protocol.IndexCreateOptions{Unique: true}),
		kvPut("a", alice),
		kvPut("b", bob),
	}
}

// indexedPebble is a Pebble state machine over indexedSeed in which "a" is
// bound to one lease.
type indexedPebble struct {
	t     *testing.T
	s     *PebbleStateMachine
	lr    *lease.Lessor
	lease int64
	next  uint64
}

func newIndexedPebble(t *testing.T) *indexedPebble {
	t.Helper()
	s, lr := openStoreWithLessor(t)
	p := &indexedPebble{t: t, s: s, lr: lr}
	for _, cmd := range indexedSeed() {
		p.wantApplied(cmd)
	}
	p.lease = int64(p.wantApplied(mustEncode(protocol.EncodeLeaseGrant(60))).Value)
	p.wantApplied(mvccPut("a", alice, p.lease))
	return p
}

// apply applies cmds in one Update, which must not fail.
func (p *indexedPebble) apply(cmds ...[]byte) []sm.Result {
	p.t.Helper()
	results, err := applyAll(p.t, p.s, p.next+1, cmds...)
	if err != nil {
		p.t.Fatalf("Update: %v", err)
	}
	p.next += uint64(len(cmds))
	return results
}

// wantApplied applies cmd, which must not be refused.
func (p *indexedPebble) wantApplied(cmd []byte) sm.Result {
	p.t.Helper()
	res := p.apply(cmd)[0]
	if msg, refused := protocol.DecodeAppError(res.Data); refused {
		p.t.Fatalf("command refused: %s", msg)
	}
	return res
}

// wantFinds fails unless an index query for name answers exactly keys.
func (p *indexedPebble) wantFinds(name string, keys ...string) {
	p.t.Helper()
	if got := indexedFinds(p.t, p.s, name); !slices.Equal(got, keys) {
		p.t.Fatalf("%s finds %q, want %q", name, got, keys)
	}
}

func (p *indexedPebble) wantValue(key, value string) {
	p.t.Helper()
	if got := string(lookupExtKey(p.t, p.s, key)); got != value {
		p.t.Fatalf("%q holds %q, want %q", key, got, value)
	}
}

func (p *indexedPebble) wantLease(key string, want int64) {
	p.t.Helper()
	if got := p.lr.LeaseOf([]byte(key)); got != want {
		p.t.Fatalf("%q bound to lease %d, want %d", key, got, want)
	}
}

// contents reads every replicated key of the store, so a comparison covers
// records, index entries, catalog records and lease bindings at once.
func (p *indexedPebble) contents() map[string]string {
	p.t.Helper()
	iter, err := p.s.db.NewIter(nil)
	if err != nil {
		p.t.Fatalf("NewIter: %v", err)
	}
	defer func() { _ = iter.Close() }()
	out := make(map[string]string)
	for iter.First(); iter.Valid(); iter.Next() {
		if !isNodeLocalKey(iter.Key()) {
			out[string(iter.Key())] = string(iter.Value())
		}
	}
	if err := iter.Error(); err != nil {
		p.t.Fatalf("iterate: %v", err)
	}
	delete(out, metaKeyLastApplied)
	return out
}

// indexedFinds is the answer of either state machine to an index query.
func indexedFinds(t *testing.T, s interface {
	Lookup(ctx context.Context, query any) (any, error)
}, name string) []string {
	t.Helper()
	got, err := s.Lookup(context.Background(), index.IndexQueryRequest{IndexName: "by_name", Value: []byte(name)})
	if err != nil {
		t.Fatalf("index query for %s: %v", name, err)
	}
	var keys []string
	for _, k := range got.([][]byte) {
		keys = append(keys, string(k))
	}
	return keys
}

func wantIndexConflict(t *testing.T, res sm.Result) {
	t.Helper()
	if msg, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorConflict {
		t.Fatalf("result = %+v (%q, kind %v, refused %v), want a conflict refusal", res, msg, kind, ok)
	}
}

// Every form that replaces a value moves the key's entry from the old name to
// the new one and binds the lease the inner command binds.
func TestPebbleStateMachine_IndexedPutMovesIndexEntry(t *testing.T) {
	for name, c := range map[string]struct {
		cmd       func(leaseID int64) []byte
		wantLease bool
	}{
		"kv put":         {cmd: func(int64) []byte { return kvPut("a", anna) }},
		"put":            {cmd: func(int64) []byte { return mvccPut("a", anna, 0) }},
		"put in a lease": {cmd: func(id int64) []byte { return mvccPut("a", anna, id) }, wantLease: true},
		"swap":           {cmd: func(int64) []byte { return swapCmd("a", alice, anna) }, wantLease: true},
	} {
		t.Run(name, func(t *testing.T) {
			p := newIndexedPebble(t)
			p.wantApplied(indexedForm(c.cmd(p.lease)))

			p.wantValue("a", anna)
			p.wantFinds("alice")
			p.wantFinds("anna", "a")
			want := int64(lease.NoLease)
			if c.wantLease {
				want = p.lease
			}
			p.wantLease("a", want)

			p.wantApplied(indexedForm(mvccPut("c", alice, 0)))
			p.wantFinds("alice", "c")
		})
	}
}

// A name another key holds refuses the write with nothing staged, and the
// command behind it in the same Update applies.
func TestPebbleStateMachine_IndexedPutUniqueConflictWritesNothing(t *testing.T) {
	for name, cmd := range map[string]func(leaseID int64) []byte{
		"kv put":                 func(int64) []byte { return kvPut("a", bob) },
		"put that drops a lease": func(int64) []byte { return mvccPut("a", bob, 0) },
		"put of a new key":       func(id int64) []byte { return mvccPut("n", bob, id) },
		"put if absent":          func(id int64) []byte { return mvccPutIfAbsent("n", bob, id) },
		"swap":                   func(int64) []byte { return swapCmd("a", alice, bob) },
	} {
		t.Run(name, func(t *testing.T) {
			p := newIndexedPebble(t)
			before := p.contents()

			wantIndexConflict(t, p.apply(indexedForm(cmd(p.lease)))[0])
			if !maps.Equal(p.contents(), before) {
				t.Fatal("a refused write changed the store")
			}
			p.wantLease("a", p.lease)
			p.wantLease("n", lease.NoLease)

			results := p.apply(indexedForm(cmd(p.lease)), indexedForm(mvccPut("c", nina, p.lease)))
			wantIndexConflict(t, results[0])
			if msg, refused := protocol.DecodeAppError(results[1].Data); refused {
				t.Fatalf("the next command was refused: %s", msg)
			}
			p.wantValue("a", alice)
			p.wantValue("c", nina)
			p.wantFinds("alice", "a")
			p.wantFinds("bob", "b")
			p.wantFinds("nina", "c")
			p.wantLease("c", p.lease)
		})
	}
}

// An absent key is stored with its entry and its lease. A present one is
// answered as not stored, before the unique check, and changes nothing.
func TestPebbleStateMachine_IndexedPutIfAbsentIndexes(t *testing.T) {
	p := newIndexedPebble(t)
	if res := p.wantApplied(indexedForm(mvccPutIfAbsent("n", nina, p.lease))); res.Value != kv.ResultStored {
		t.Fatalf("result = %+v, want stored", res)
	}
	p.wantValue("n", nina)
	p.wantFinds("nina", "n")
	p.wantLease("n", p.lease)

	before := p.contents()
	for name, value := range map[string]string{"a free name": anna, "a taken name": bob, "no name": "gone"} {
		if res := p.wantApplied(indexedForm(mvccPutIfAbsent("a", value, 0))); res.Value != kv.ResultNotStored {
			t.Fatalf("%s over a present key: result = %+v, want not stored", name, res)
		}
		if !maps.Equal(p.contents(), before) {
			t.Fatalf("%s over a present key changed the store", name)
		}
	}
	p.wantLease("a", p.lease)
}

// A delete takes the record, its entry and its lease binding, and leaves the
// name free. A delete of an absent key changes nothing.
func TestPebbleStateMachine_IndexedDeleteRemovesIndexEntry(t *testing.T) {
	p := newIndexedPebble(t)
	before := p.contents()
	p.wantApplied(indexedForm(mvccDelete("absent")))
	if !maps.Equal(p.contents(), before) {
		t.Fatal("a delete of an absent key changed the store")
	}

	p.wantApplied(indexedForm(mvccDelete("a")))
	p.wantValue("a", "")
	p.wantFinds("alice")
	p.wantFinds("bob", "b")
	p.wantLease("a", lease.NoLease)

	p.wantApplied(indexedForm(mvccPut("c", alice, 0)))
	p.wantFinds("alice", "c")
}

// A value that gives the index no term still releases the entry of the value
// it replaces, so the name is free for another key.
func TestPebbleStateMachine_IndexedWriteNonObjectReleasesEntries(t *testing.T) {
	writes := map[string]func(value string, leaseID int64) []byte{
		"kv put":         func(v string, _ int64) []byte { return kvPut("a", v) },
		"put":            func(v string, _ int64) []byte { return mvccPut("a", v, 0) },
		"put in a lease": func(v string, id int64) []byte { return mvccPut("a", v, id) },
		"swap":           func(v string, _ int64) []byte { return swapCmd("a", alice, v) },
	}
	values := map[string]string{
		"plain text":           "gone",
		"an empty value":       "",
		"a JSON array":         `["alice"]`,
		"an object without it": `{"other":"alice"}`,
	}
	for name, write := range writes {
		for valueName, value := range values {
			t.Run(name+" of "+valueName, func(t *testing.T) {
				p := newIndexedPebble(t)
				p.wantApplied(indexedForm(write(value, p.lease)))
				p.wantValue("a", value)
				p.wantFinds("alice")

				p.wantApplied(indexedForm(mvccPut("c", alice, 0)))
				p.wantFinds("alice", "c")
			})
		}
	}
	for valueName, value := range values {
		t.Run("put if absent of "+valueName, func(t *testing.T) {
			p := newIndexedPebble(t)
			p.wantApplied(indexedForm(mvccDelete("a")))
			if res := p.wantApplied(indexedForm(mvccPutIfAbsent("a", value, p.lease))); res.Value != kv.ResultStored {
				t.Fatalf("result = %+v, want stored", res)
			}
			p.wantValue("a", value)
			p.wantFinds("alice")
			p.wantApplied(indexedForm(mvccPut("c", alice, 0)))
			p.wantFinds("alice", "c")
		})
	}
}

// Each form checks the index before it writes, so a strict unique index stays
// strict and its catalog record stays as it was: in place, after a reopen and
// in a store recovered from a snapshot.
func TestPebbleStateMachine_IndexedWriteKeepsStrictMark(t *testing.T) {
	r := newStrictReviewStore(t)
	r.apply(strictCreate(1, ""), keyOrderPut(t, 2, 1, "one"), keyOrderPut(t, 3, 2, "two"))
	r.wantStrict("after the create", true)
	record := catalogRecord(t, r.s)

	next := uint64(4)
	for _, step := range []struct {
		name string
		cmd  []byte
	}{
		{"kv put", kvPut("doc/1", string(recordOf(t, "uno")))},
		{"put", mvccPut("doc/1", string(recordOf(t, "eins")), 0)},
		{"put if absent", mvccPutIfAbsent("doc/3", string(recordOf(t, "three")), 0)},
		{"swap", swapCmd("doc/3", string(recordOf(t, "three")), string(recordOf(t, "drei")))},
		{"delete", mvccDelete("doc/2")},
	} {
		r.apply(sm.Entry{Index: next, Cmd: indexedForm(step.cmd)})
		next++
		r.wantStrict("after the "+step.name, true)
	}

	check := func(when string, r *strictReviewStore) {
		t.Helper()
		r.wantStrict(when, true)
		if got := catalogRecord(t, r.s); !reflect.DeepEqual(got, record) {
			t.Fatalf("%s: catalog record = %+v, want %+v", when, got, record)
		}
		if got, want := uniqueStrictKeys(t, r.s), []string{"doc/1", "doc/3"}; !slices.Equal(got, want) {
			t.Fatalf("%s: index holds %q, want %q", when, got, want)
		}
	}
	check("in place", r)
	r.reopen()
	check("after a reopen", r)
	recovered := newStrictReviewStore(t)
	snapshotInto(t, r.s, recovered.s)
	check("after a snapshot recovery", recovered)

	for _, on := range []*strictReviewStore{r, recovered} {
		res := applyExtEntries(t, on.s, []sm.Entry{{Index: next, Cmd: indexedForm(mvccPut("doc/4", string(recordOf(t, "eins")), 0))}})
		wantIndexConflict(t, res[0])
		on.wantStrict("after a refused put", true)
	}
}

// A guard goes around the form: a refused guard changes nothing, a held one
// applies the form with its index rule.
func TestPebbleStateMachine_IndexedWriteUnderAGuard(t *testing.T) {
	p := newIndexedPebble(t)
	form := indexedForm(mvccPut("a", "gone", p.lease))

	before := p.contents()
	res := p.apply(guardedEntry(t, 0, "b", form).Cmd)[0]
	if key, refused := protocol.DecodeGuardRefusal(res.Data); !refused || string(key) != "b" {
		t.Fatalf("result = %+v, want a guard refusal naming b", res)
	}
	if !maps.Equal(p.contents(), before) {
		t.Fatal("a refused guard changed the store")
	}

	wantIndexConflict(t, p.apply(guardedEntry(t, 0, "fence", indexedForm(mvccPut("a", bob, 0))).Cmd)[0])
	if !maps.Equal(p.contents(), before) {
		t.Fatal("a refused write under a guard changed the store")
	}

	p.wantApplied(guardedEntry(t, 0, "fence", form).Cmd)
	p.wantValue("a", "gone")
	p.wantFinds("alice")
	p.wantLease("a", p.lease)
}

// Replicas batch the same entries differently, so a form must read the writes
// that stand before it in its own Update as it reads committed ones.
func TestPebbleStateMachine_IndexedWriteGroupingIndependent(t *testing.T) {
	cmds := append(indexedSeed(),
		indexedForm(mvccPut("a", anna, 0)),
		indexedForm(mvccPut("c", alice, 0)),
		indexedForm(mvccPut("b", anna, 0)), // conflict with a
		indexedForm(swapCmd("c", alice, "gone")),
		indexedForm(mvccPutIfAbsent("d", alice, 0)),
		indexedForm(mvccPutIfAbsent("d", bob, 0)), // present
		indexedForm(mvccDelete("b")),
		indexedForm(kvPut("e", bob)),
		indexedForm(mvccPut("c", bob, 0)), // conflict with e
	)
	entries := make([]sm.Entry, len(cmds))
	for i, cmd := range cmds {
		entries[i] = sm.Entry{Index: uint64(i) + 1, Cmd: cmd}
	}

	var wantResults []sm.Result
	var wantHash uint64
	for i, g := range groupingsFor(len(entries)) {
		s := newTestPebbleSM(t)
		results := make([]sm.Result, len(entries))
		off := 0
		for _, size := range g.sizes {
			if err := s.Update(context.Background(), entries[off:off+size], results[off:off+size]); err != nil {
				t.Fatalf("%s: Update: %v", g.name, err)
			}
			off += size
		}
		hash, err := s.GetHash()
		if err != nil {
			t.Fatalf("%s: GetHash: %v", g.name, err)
		}
		if i == 0 {
			wantResults, wantHash = results, hash
			wantIndexConflict(t, results[5])
			wantIndexConflict(t, results[11])
		}
		if hash != wantHash || !reflect.DeepEqual(results, wantResults) {
			t.Fatalf("%s: hash %d, results %+v; want %d, %+v", g.name, hash, results, wantHash, wantResults)
		}
		for name, want := range map[string][]string{"alice": {"d"}, "anna": {"a"}, "bob": {"e"}} {
			if got := indexedFinds(t, s, name); !slices.Equal(got, want) {
				t.Fatalf("%s: %s finds %q, want %q", g.name, name, got, want)
			}
		}
	}
}

// A replica that cannot read the old value does not know which entries to
// release, so the apply stops instead of taking the record as absent. A form
// that does not decode stops it too.
func TestPebbleStateMachine_IndexedWriteReadFaultStopsApply(t *testing.T) {
	for name, cmd := range map[string][]byte{
		"kv put":        kvPut("a", "gone"),
		"put":           mvccPut("a", "gone", 0),
		"put if absent": mvccPutIfAbsent("a", "gone", 0),
		"swap":          swapCmd("a", alice, "gone"),
		"delete":        mvccDelete("a"),
	} {
		t.Run(name, func(t *testing.T) {
			s, armed := newReadFaultPebbleSM(t)
			if _, err := applyAll(t, s, 1, indexedSeed()...); err != nil {
				t.Fatalf("seed: %v", err)
			}
			if err := s.db.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			armed.Store(true)
			_, err := applyAll(t, s, 4, indexedForm(cmd))
			armed.Store(false)
			if !errors.Is(err, errorfs.ErrInjected) {
				t.Fatalf("Update = %v, want the read fault", err)
			}
		})
	}

	_, err := applyAll(t, newTestPebbleSM(t), 1, []byte{protocol.OpIndexedWrite, protocol.OpIndexDrop, 0})
	var invalid *protocol.InvalidCommandError
	if !errors.As(err, &invalid) {
		t.Fatalf("Update of a malformed form = %v, want *protocol.InvalidCommandError", err)
	}
}

// A log written before the form must replay as it applied: the MVCC commands
// leave the index alone, and a put or swap of a value that is no JSON object
// keeps the old entry.
func TestPebbleStateMachine_WriteWithoutTheFormUnchanged(t *testing.T) {
	for name, c := range map[string]struct {
		cmd  []byte
		key  string
		want string
	}{
		"kv put of no object": {kvPut("a", "gone"), "a", "gone"},
		"swap to no object":   {swapCmd("a", alice, "gone"), "a", "gone"},
		"put":                 {mvccPut("a", anna, 0), "a", anna},
		"put of a taken name": {mvccPut("a", bob, 0), "a", bob},
		"put if absent":       {mvccPutIfAbsent("n", anna, 0), "n", anna},
		"delete":              {mvccDelete("a"), "a", ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := newIndexedPebble(t)
			p.wantApplied(c.cmd)
			p.wantValue(c.key, c.want)
			p.wantFinds("alice", "a")
			p.wantFinds("bob", "b")
			p.wantFinds("anna")
		})
	}
	t.Run("put clears a strict mark", func(t *testing.T) {
		r := newStrictReviewStore(t)
		r.apply(strictCreate(1, ""), keyOrderPut(t, 2, 1, "one"))
		r.apply(sm.Entry{Index: 3, Cmd: mvccPut("doc/1", string(recordOf(t, "uno")), 0)})
		r.wantStrict("after a plain put", false)
	})
}

// The Pebble state machine and the MVCC engine give one answer to one form:
// the same refusal or outcome, the same values, lease bindings and index
// queries afterwards.
func TestPebbleStateMachine_IndexedWriteMatchesMVCCEngine(t *testing.T) {
	fixed := func(cmd []byte) func(int64) []byte { return func(int64) []byte { return cmd } }
	for name, c := range map[string]struct {
		cmd func(leaseID int64) []byte
		// outcome says that the result's Value is a stored/swapped answer
		// rather than a count each engine reports in its own way.
		outcome bool
	}{
		"kv put of a new key":                   {cmd: fixed(kvPut("n", nina))},
		"kv put over a leased key":              {cmd: fixed(kvPut("a", anna))},
		"kv put of no object":                   {cmd: fixed(kvPut("a", "gone"))},
		"kv put of a taken name":                {cmd: fixed(kvPut("a", bob))},
		"put under a lease":                     {cmd: func(id int64) []byte { return mvccPut("b", anna, id) }},
		"put that drops the lease":              {cmd: fixed(mvccPut("a", alice, 0))},
		"put of no object":                      {cmd: fixed(mvccPut("a", `["alice"]`, 0))},
		"put of a taken name":                   {cmd: func(id int64) []byte { return mvccPut("n", alice, id) }},
		"put under an unknown lease":            {cmd: fixed(mvccPut("a", anna, 999999))},
		"put if absent of a new key":            {cmd: func(id int64) []byte { return mvccPutIfAbsent("n", nina, id) }, outcome: true},
		"put if absent of a taken name":         {cmd: func(id int64) []byte { return mvccPutIfAbsent("n", bob, id) }, outcome: true},
		"put if absent, key and name are taken": {cmd: fixed(mvccPutIfAbsent("b", alice, 0)), outcome: true},
		"swap":                                  {cmd: fixed(swapCmd("a", alice, anna)), outcome: true},
		"swap to no object":                     {cmd: fixed(swapCmd("a", alice, "gone")), outcome: true},
		"swap to a taken name":                  {cmd: fixed(swapCmd("a", alice, bob)), outcome: true},
		"lost swap to a taken name":             {cmd: fixed(swapCmd("a", anna, bob)), outcome: true},
		"swap of an absent key":                 {cmd: fixed(swapCmd("n", anna, bob)), outcome: true},
		"delete":                                {cmd: fixed(mvccDelete("a"))},
		"delete of an absent key":               {cmd: fixed(mvccDelete("n"))},
	} {
		t.Run(name, func(t *testing.T) {
			p := newIndexedPebble(t)
			got := p.apply(indexedForm(c.cmd(p.lease)))[0]

			m, lr := newTestMVCCWithLessor(t)
			applyLeaseEntries(t, m, 1, indexedSeed()...)
			id := int64(applyLeaseEntries(t, m, 4, mustEncode(protocol.EncodeLeaseGrant(60)))[0].Value)
			applyLeaseEntries(t, m, 5, mvccPut("a", alice, id))
			want := applyLeaseEntries(t, m, 6, indexedForm(c.cmd(id)))[0]

			gotMsg, gotKind, gotRefused := protocol.DecodeAppErrorKind(got.Data)
			wantMsg, wantKind, wantRefused := protocol.DecodeAppErrorKind(want.Data)
			if gotRefused != wantRefused || gotKind != wantKind || gotMsg != wantMsg {
				t.Fatalf("refusal = %v %v %q, want %v %v %q", gotRefused, gotKind, gotMsg, wantRefused, wantKind, wantMsg)
			}
			if c.outcome && got.Value != want.Value {
				t.Fatalf("outcome = %d, want %d", got.Value, want.Value)
			}
			for _, name := range []string{"alice", "anna", "bob", "nina"} {
				if g, w := indexedFinds(t, p.s, name), indexedFinds(t, m, name); !slices.Equal(g, w) {
					t.Fatalf("%s finds %q, want %q", name, g, w)
				}
			}
			for _, key := range []string{"a", "b", "n"} {
				if g, w := string(lookupExtKey(t, p.s, key)), mvccValue(t, m, key); g != w {
					t.Fatalf("%q holds %q, want %q", key, g, w)
				}
				g, w := p.lr.LeaseOf([]byte(key)), lr.LeaseOf([]byte(key))
				if (g == p.lease) != (w == id) || (g == lease.NoLease) != (w == lease.NoLease) {
					t.Fatalf("%q bound to lease %d of %d, want %d of %d", key, g, p.lease, w, id)
				}
			}
		})
	}
}

// mvccValue is the value key holds, empty when it is absent.
func mvccValue(t *testing.T, m *MVCCStateMachine, key string) string {
	t.Helper()
	got, err := m.Lookup(context.Background(), service.MVCCGetQuery{Key: []byte(key)})
	var notFound *mvcc.KeyNotFoundError
	if errors.As(err, &notFound) {
		return ""
	}
	if err != nil {
		t.Fatalf("Lookup %s: %v", key, err)
	}
	return string(got.(*service.KeyValue).Value)
}
