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
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/pebbleindex"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// replaceRecords are the keys the replacement tests write. Each holds
// {"n": "<its last character>"}.
var replaceRecords = []string{"doc/1", "doc/2", "doc/3", "doc/4", "doc/5", "other/1"}

func replaceRecordValue(key string) string {
	return `{"n":"` + key[len(key)-1:] + `"}`
}

func replacePut(key string) []byte { return putCmd(key, replaceRecordValue(key)) }

func replaceCreate(opts protocol.IndexCreateOptions) []byte { return createCmd("by_n", "n", opts) }

// openReplaceStore opens the store fs holds, with a lessor.
func openReplaceStore(t *testing.T, fs vfs.FS) *PebbleStateMachine {
	t.Helper()
	s := NewPebbleStateMachine(&pebble.Options{FS: fs})
	lr := lease.NewLessor()
	s.SetLessor(lr)
	if _, err := s.Open(context.Background(), "sm", nil); err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		lr.Close()
		_ = s.Close(context.Background())
	})
	return s
}

// setUpReplaceStore writes every record of replaceRecords but doc/5 to s,
// doc/4 under a lease, and then creates by_n when had names a definition. It
// returns the lease.
func setUpReplaceStore(t *testing.T, s *PebbleStateMachine, had *protocol.IndexCreateOptions) (leaseID int64) {
	t.Helper()
	granted := mustApply(t, s, 1, mustEncode(protocol.EncodeLeaseGrant(600)))
	leaseID = int64(granted[0].Value)
	mustApply(t, s, 2, replacePut("doc/1"), replacePut("doc/2"), replacePut("doc/3"), replacePut("other/1"),
		mustEncode(protocol.EncodeMVCCPut([]byte("doc/4"), []byte(replaceRecordValue("doc/4")), leaseID)))
	if had != nil {
		mustApply(t, s, 10, replaceCreate(*had))
	}
	return leaseID
}

// mustApply applies cmds in one Update and returns the results.
func mustApply(t *testing.T, s *PebbleStateMachine, first uint64, cmds ...[]byte) []sm.Result {
	t.Helper()
	res, err := applyAll(t, s, first, cmds...)
	if err != nil {
		t.Fatalf("Update at %d: %v", first, err)
	}
	return res
}

// mustApplyApart applies each of cmds in an Update of its own and returns
// the results.
func mustApplyApart(t *testing.T, s *PebbleStateMachine, first uint64, cmds ...[]byte) []sm.Result {
	t.Helper()
	var out []sm.Result
	for i, c := range cmds {
		out = append(out, mustApply(t, s, first+uint64(i), c)...)
	}
	return out
}

// rawIndexEntries returns every key and value storage holds in the key range
// of index name.
func rawIndexEntries(t *testing.T, s *PebbleStateMachine, name string) [][2]string {
	t.Helper()
	start, end := pebbleindex.KeyRange(name)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		t.Fatalf("NewIter: %v", err)
	}
	defer func() { _ = iter.Close() }()
	var out [][2]string
	for iter.First(); iter.Valid(); iter.Next() {
		out = append(out, [2]string{string(iter.Key()), string(iter.Value())})
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iter: %v", err)
	}
	return out
}

// liveRecords returns the records of s under prefix, read by key.
func liveRecords(t *testing.T, s *PebbleStateMachine, prefix string) []string {
	t.Helper()
	var live []string
	for _, key := range replaceRecords {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if v, err := s.BytesLookup([]byte(key)); err == nil && v != nil {
			live = append(live, key)
		}
	}
	return live
}

// assertIndexHolds fails unless the raw entries of by_n name exactly the
// records want, one entry each, and a scan of by_n answers them.
func assertIndexHolds(t *testing.T, s *PebbleStateMachine, want []string) {
	t.Helper()
	assertNamedIndexHolds(t, s, "by_n", want)
}

// assertNamedIndexHolds is assertIndexHolds for index name.
func assertNamedIndexHolds(t *testing.T, s *PebbleStateMachine, name string, want []string) {
	t.Helper()
	var stored []string
	for _, entry := range rawIndexEntries(t, s, name) {
		// An entry's key ends with the record's key and its four-byte length.
		key := entry[0][:len(entry[0])-4]
		i := slices.IndexFunc(replaceRecords, func(r string) bool { return strings.HasSuffix(key, r) })
		if i < 0 {
			t.Fatalf("raw entry %q names no record", entry[0])
		}
		stored = append(stored, replaceRecords[i])
	}
	slices.Sort(stored)
	if !slices.Equal(stored, want) {
		t.Errorf("raw entries of %s name %q; want %q", name, stored, want)
	}
	assertNamedIndexAnswers(t, s, name, want)
}

// assertIndexAnswers fails unless a scan of by_n answers exactly the records
// want.
func assertIndexAnswers(t *testing.T, s *PebbleStateMachine, want []string) {
	t.Helper()
	assertNamedIndexAnswers(t, s, "by_n", want)
}

// assertNamedIndexAnswers is assertIndexAnswers for index name.
func assertNamedIndexAnswers(t *testing.T, s *PebbleStateMachine, name string, want []string) {
	t.Helper()
	got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: name})
	if err != nil {
		t.Fatalf("scan of %s: %v", name, err)
	}
	var answered []string
	for _, keys := range got.(map[string][][]byte) {
		for _, k := range keys {
			answered = append(answered, string(k))
		}
	}
	slices.Sort(answered)
	if !slices.Equal(answered, want) {
		t.Errorf("a scan of %s answers %q; want %q", name, answered, want)
	}
}

// TestIndexReplace_DeleteRacesLegacyCreate applies a delete, a put and then a
// create without KeyOrderRecord in one Update, for each form of the delete
// and of the create, over a fresh name and over an index the create
// replaces. The raw entries hold no deleted record, hold the put, and equal
// those of a second store that applied each command in an Update of its own.
func TestIndexReplace_DeleteRacesLegacyCreate(t *testing.T) {
	deleteOp := func(key string) []byte {
		return mustEncode(protocol.EncodeOp(protocol.OpMVCCDelete, []byte(key), nil, nil, 0))
	}
	deletes := []struct {
		name string
		// gone is the record the command deletes, "" for none.
		gone string
		cmd  func(leaseID int64) []byte
	}{
		{"no delete", "", nil},
		{"delete", "doc/2", func(int64) []byte { return mustEncode(kv.EncodeDelete([]byte("doc/2"))) }},
		{"compare and delete", "doc/2", func(int64) []byte {
			return mustEncode(protocol.EncodeCompareAndDelete([]byte("doc/2"), []byte(replaceRecordValue("doc/2"))))
		}},
		{"delete range", "doc/2", func(int64) []byte {
			return mustEncode(protocol.EncodeDeleteRange([]byte("doc/2"), []byte("doc/3")))
		}},
		{"batch delete op", "doc/2", func(int64) []byte { return mustEncode(protocol.EncodeBatch([][]byte{deleteOp("doc/2")})) }},
		{"transaction delete op", "doc/2", func(int64) []byte {
			return mustEncode(protocol.EncodeTransaction(nil, [][]byte{deleteOp("doc/2")}, nil))
		}},
		{"MVCC delete", "doc/4", func(int64) []byte { return mustEncode(protocol.EncodeMVCCDelete([]byte("doc/4"))) }},
		{"lease revoke", "doc/4", func(id int64) []byte { return mustEncode(protocol.EncodeLeaseRevoke(id)) }},
	}
	creates := []struct {
		name string
		opts protocol.IndexCreateOptions
		// had is the existing index the create replaces.
		had protocol.IndexCreateOptions
	}{
		{"text", protocol.IndexCreateOptions{}, protocol.IndexCreateOptions{Numeric: true}},
		{"numeric", protocol.IndexCreateOptions{Numeric: true}, protocol.IndexCreateOptions{}},
		{"rescope", protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "doc/"}, protocol.IndexCreateOptions{KeyPrefix: "other/"}},
	}
	for _, d := range deletes {
		for _, c := range creates {
			for _, over := range []struct {
				name string
				had  *protocol.IndexCreateOptions
			}{{"fresh name", nil}, {"existing index", &c.had}} {
				t.Run(d.name+", "+c.name+", "+over.name, func(t *testing.T) {
					grouped, apart := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
					leaseID := setUpReplaceStore(t, grouped, over.had)
					if other := setUpReplaceStore(t, apart, over.had); other != leaseID {
						t.Fatalf("the stores granted leases %d and %d; want one ID", leaseID, other)
					}
					var cmds [][]byte
					if d.cmd != nil {
						cmds = append(cmds, d.cmd(leaseID))
					}
					cmds = append(cmds, replacePut("doc/5"), replaceCreate(c.opts))

					inOne, inMany := mustApply(t, grouped, 20, cmds...), mustApplyApart(t, apart, 20, cmds...)
					if !reflect.DeepEqual(inOne, inMany) {
						t.Errorf("results in one Update = %+v; one command per Update = %+v", inOne, inMany)
					}
					want := liveRecords(t, grouped, c.opts.KeyPrefix)
					if slices.Contains(want, d.gone) || !slices.Contains(want, "doc/5") {
						t.Fatalf("live records = %q; want doc/5 and not %q", want, d.gone)
					}
					assertIndexHolds(t, grouped, want)
					if got, sep := rawIndexEntries(t, grouped, "by_n"), rawIndexEntries(t, apart, "by_n"); !slices.Equal(got, sep) {
						t.Errorf("raw entries after one Update = %q; one command per Update = %q", got, sep)
					}
				})
			}
		}
	}
}

// TestIndexReplace_UnflaggedRescope applies a create without Rescope at
// another KeyPrefix than its index has. With the value type the index holds
// it changes nothing; with another it rebuilds the index at its own scope
// from the records its Update leaves there.
func TestIndexReplace_UnflaggedRescope(t *testing.T) {
	del := mustEncode(kv.EncodeDelete([]byte("doc/2")))

	t.Run("same value type", func(t *testing.T) {
		s := openReplaceStore(t, vfs.NewMem())
		setUpReplaceStore(t, s, &protocol.IndexCreateOptions{KeyPrefix: "doc/"})
		before := rawIndexEntries(t, s, "by_n")
		res := mustApply(t, s, 20, replaceCreate(protocol.IndexCreateOptions{KeyPrefix: "other/"}))
		if res[0].Value != 1 || len(res[0].Data) != 0 {
			t.Errorf("create = %+v; want 1", res[0])
		}
		if got := rawIndexEntries(t, s, "by_n"); !slices.Equal(got, before) {
			t.Errorf("raw entries after the create = %q; want %q", got, before)
		}
		if got := string(s.indexScopes["by_n"]); got != "doc/" {
			t.Errorf("scope after the create = %q; want doc/", got)
		}
		mustApply(t, s, 21, del)
		assertIndexHolds(t, s, []string{"doc/1", "doc/3", "doc/4"})
	})

	t.Run("another value type", func(t *testing.T) {
		grouped, apart := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
		cmds := [][]byte{del, replacePut("doc/5"), replaceCreate(protocol.IndexCreateOptions{KeyPrefix: "doc/", Numeric: true})}
		for _, s := range []*PebbleStateMachine{grouped, apart} {
			setUpReplaceStore(t, s, &protocol.IndexCreateOptions{KeyPrefix: "other/"})
		}
		inOne, inMany := mustApply(t, grouped, 20, cmds...), mustApplyApart(t, apart, 20, cmds...)
		if !reflect.DeepEqual(inOne, inMany) {
			t.Errorf("results in one Update = %+v; one command per Update = %+v", inOne, inMany)
		}
		if got := string(grouped.indexScopes["by_n"]); got != "doc/" {
			t.Errorf("scope after the create = %q; want doc/", got)
		}
		assertIndexHolds(t, grouped, []string{"doc/1", "doc/3", "doc/4", "doc/5"})
		if got, sep := rawIndexEntries(t, grouped, "by_n"), rawIndexEntries(t, apart, "by_n"); !slices.Equal(got, sep) {
			t.Errorf("raw entries after one Update = %q; one command per Update = %q", got, sep)
		}
	})
}

// TestIndexReplace_CrashAtEachStep stops an Update that deletes a record,
// puts one and replaces or drops their recorded index: by a crash after each
// chunk the replacement commits ahead of the Update and before the Update's
// own commit, and by a commit that fails. The store reopened then holds the
// raw entries from before the Update, byte for byte, and answers from them;
// the Update applied again leaves the complete replacement, and so does a
// reopen after that.
func TestIndexReplace_CrashAtEachStep(t *testing.T) {
	had := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true, KeyPrefix: "doc/"}
	indexed := []string{"doc/1", "doc/2", "doc/3", "doc/4"}
	for _, tc := range []struct {
		name string
		cmd  []byte
		want []string
		// chunked replacements commit their entries ahead of the Update.
		chunked bool
		// recorded replacements are published again by a reopen.
		recorded bool
	}{
		{name: "legacy", chunked: true, want: []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"},
			cmd: replaceCreate(protocol.IndexCreateOptions{Numeric: true})},
		{name: "flagged rescope", chunked: true, recorded: true, want: []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"},
			cmd: replaceCreate(protocol.IndexCreateOptions{Numeric: true, KeyOrder: true, Catalog: true, Rescope: true})},
		{name: "ordered", recorded: true, want: []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"},
			cmd: replaceCreate(protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true, Rescope: true})},
		{name: "drop", cmd: mustEncode(protocol.EncodeIndexDrop("by_n"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withChunkKeys(t, 2)
			cmds := [][]byte{mustEncode(kv.EncodeDelete([]byte("doc/2"))), replacePut("doc/5"), tc.cmd}

			healthy := openReplaceStore(t, vfs.NewMem())
			setUpReplaceStore(t, healthy, &had)
			mustApplyApart(t, healthy, 20, cmds...)
			replaced := rawIndexEntries(t, healthy, "by_n")
			if len(replaced) != len(tc.want) {
				t.Fatalf("the replacement holds %d entries; want %d", len(replaced), len(tc.want))
			}

			fs := vfs.NewCrashableMem()
			s := openReplaceStore(t, fs)
			setUpReplaceStore(t, s, &had)
			before := rawIndexEntries(t, s, "by_n")

			// A crash leaves what was written to storage up to it.
			stopped := map[string]vfs.FS{}
			crash := func(step string) {
				stopped[step] = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 100, RNG: rand.New(rand.NewPCG(1, 2))})
			}
			chunks := 0
			backfillChunkHook = func(_, _ *pebble.Batch) {
				chunks++
				crash("crash at chunk " + string(rune('0'+chunks)))
			}
			commit := commitPebbleBatch
			commitFailed := errors.New("injected commit failure")
			commitPebbleBatch = func(*pebble.Batch) error {
				crash("crash at the commit")
				return commitFailed
			}
			_, err := applyAll(t, s, 20, cmds...)
			commitPebbleBatch = commit
			backfillChunkHook = nil
			if !errors.Is(err, commitFailed) {
				t.Fatalf("Update with a failing commit = %v; want %v", err, commitFailed)
			}
			if (chunks > 0) != tc.chunked {
				t.Fatalf("the replacement committed %d chunks; want some = %v", chunks, tc.chunked)
			}
			if err := s.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}
			stopped["failed commit"] = fs

			for step, fs := range stopped {
				t.Run(step, func(t *testing.T) {
					s := openReplaceStore(t, fs)
					if got := rawIndexEntries(t, s, "by_n"); !slices.Equal(got, before) {
						t.Errorf("raw entries after the reopen = %q; want %q", got, before)
					}
					assertIndexAnswers(t, s, indexed)
					assertReplaced := func(what string, s *PebbleStateMachine) {
						t.Helper()
						if got := rawIndexEntries(t, s, "by_n"); !slices.Equal(got, replaced) {
							t.Errorf("raw entries after the %s = %q; want %q", what, got, replaced)
						}
					}
					mustApply(t, s, 20, cmds...)
					assertReplaced("replay", s)
					if tc.want != nil {
						assertIndexHolds(t, s, tc.want)
					}
					if err := s.Close(context.Background()); err != nil {
						t.Fatalf("Close: %v", err)
					}
					s = openReplaceStore(t, fs)
					assertReplaced("reopen that follows it", s)
					if tc.recorded {
						assertIndexAnswers(t, s, tc.want)
					}
				})
			}
		})
	}
}

// TestIndexReplace_SharerAfterParentReplacement replaces and drops index "a",
// whose key range holds the entries of "a:b" and "a:c": both keep an entry
// for every live record, whether the replacement is committed ahead of its
// Update in chunks or staged in it. A sharer whose refill fails is withdrawn
// with its catalog record and leaves no entry, and the other one stays whole.
// An Update that does not commit leaves every index as it was.
func TestIndexReplace_SharerAfterParentReplacement(t *testing.T) {
	ordered := protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true}
	sharers := []string{"a:b", "a:c"}
	type replacement struct {
		name string
		had  protocol.IndexCreateOptions
		cmd  []byte
		// parentPuts is the number of the parent's entries backfillPutHook
		// sees before the first of a sharer's.
		parentPuts int
		// drops marks the replacement that leaves no parent.
		drops bool
	}
	replacements := []replacement{
		{name: "value type", cmd: createCmd("a", "n", protocol.IndexCreateOptions{Numeric: true})},
		{name: "rescope", had: protocol.IndexCreateOptions{KeyPrefix: "other/"},
			cmd: createCmd("a", "n", protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "doc/"})},
		{name: "ordered", cmd: createCmd("a", "n", ordered), parentPuts: 5},
		{name: "drop", cmd: mustEncode(protocol.EncodeIndexDrop("a")), drops: true},
	}
	setUp := func(t *testing.T, s *PebbleStateMachine, r replacement, sharer protocol.IndexCreateOptions) {
		t.Helper()
		setUpReplaceStore(t, s, nil)
		mustApplyApart(t, s, 10, createCmd("a", "n", r.had), createCmd("a:b", "n", sharer), createCmd("a:c", "n", sharer))
	}
	// parentAnswers fails unless "a" answers the value of each of want.
	parentAnswers := func(t *testing.T, s *PebbleStateMachine, want []string) {
		t.Helper()
		for _, key := range want {
			keys, err := s.indexes["a"].Get([]byte(key[len(key)-1:]))
			if err != nil || !slices.ContainsFunc(keys, func(k []byte) bool { return string(k) == key }) {
				t.Errorf("a answers %q for the value of %s (%v)", keys, key, err)
			}
		}
	}

	for _, r := range replacements {
		for _, sharer := range []struct {
			name string
			opts protocol.IndexCreateOptions
		}{{"raw text", protocol.IndexCreateOptions{}}, {"ordered", ordered}} {
			for _, with := range []struct {
				name string
				cmds [][]byte
			}{
				{"alone", nil},
				{"after writes", [][]byte{mustEncode(kv.EncodeDelete([]byte("doc/2"))), replacePut("doc/5")}},
			} {
				t.Run(r.name+", "+sharer.name+" sharers, "+with.name, func(t *testing.T) {
					withChunkKeys(t, 2)
					fs := vfs.NewMem()
					s := openReplaceStore(t, fs)
					setUp(t, s, r, sharer.opts)
					before := rawIndexEntries(t, s, "a")
					cmds := append(slices.Clone(with.cmds), r.cmd)

					commit := commitPebbleBatch
					commitFailed := errors.New("injected commit failure")
					commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
					_, err := applyAll(t, s, 20, cmds...)
					commitPebbleBatch = commit
					if !errors.Is(err, commitFailed) {
						t.Fatalf("Update with a failing commit = %v; want %v", err, commitFailed)
					}
					// The undo of committed chunks runs before the next read.
					if err := s.settleAbandonedBuilds(); err != nil {
						t.Fatalf("settleAbandonedBuilds: %v", err)
					}
					if got := rawIndexEntries(t, s, "a"); !slices.Equal(got, before) {
						t.Errorf("raw entries after a failed commit = %q; want %q", got, before)
					}
					for _, name := range sharers {
						assertNamedIndexHolds(t, s, name, liveRecords(t, s, ""))
					}

					mustApply(t, s, 20, cmds...)
					for _, name := range sharers {
						assertNamedIndexHolds(t, s, name, liveRecords(t, s, ""))
					}
					if _, held := s.indexes["a"]; held == r.drops {
						t.Errorf("a is published = %v; want %v", held, !r.drops)
					}
					if !r.drops {
						parentAnswers(t, s, liveRecords(t, s, "doc/"))
					}
					// The refilled sharers follow the writes after them.
					mustApply(t, s, 40, mustEncode(kv.EncodeDelete([]byte("doc/1"))), replacePut("doc/2"))
					for _, name := range sharers {
						assertNamedIndexHolds(t, s, name, liveRecords(t, s, ""))
					}
					if !sharer.opts.Catalog {
						return
					}
					if err := s.Close(context.Background()); err != nil {
						t.Fatalf("Close: %v", err)
					}
					s = openReplaceStore(t, fs)
					for _, name := range sharers {
						assertNamedIndexHolds(t, s, name, liveRecords(t, s, ""))
					}
				})
			}
		}

		for _, chunked := range []bool{true, false} {
			name := r.name + ", a refill that fails"
			var cmds [][]byte
			if !chunked {
				name += ", after a write"
				cmds = append(cmds, replacePut("doc/1"))
			}
			cmds = append(cmds, r.cmd)
			t.Run(name, func(t *testing.T) {
				withChunkKeys(t, 2)
				fs := vfs.NewMem()
				s := openReplaceStore(t, fs)
				setUp(t, s, r, ordered)

				puts := 0
				backfillPutHook = func([]byte) error {
					if puts++; puts == r.parentPuts+2 {
						return errors.New("injected put failure")
					}
					return nil
				}
				defer func() { backfillPutHook = nil }()
				mustApply(t, s, 20, cmds...)
				backfillPutHook = nil

				withdrawn := func(when string, s *PebbleStateMachine) {
					t.Helper()
					list, err := s.Lookup(context.Background(), index.IndexListRequest{})
					if err != nil {
						t.Fatalf("list %s: %v", when, err)
					}
					if names := list.([]string); slices.Contains(names, "a:b") || !slices.Contains(names, "a:c") {
						t.Errorf("indexes %s = %q; want a:c and no a:b", when, names)
					}
					var notFound *index.NotFoundError
					if _, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "a:b"}); !errors.As(err, &notFound) {
						t.Errorf("scan of a:b %s = %v; want an index.NotFoundError", when, err)
					}
					if record, err := s.BytesLookup(index.CatalogKey("a:b")); err == nil && record != nil {
						t.Errorf("catalog record of a:b %s = %q; want none", when, record)
					}
					if got := rawIndexEntries(t, s, "a:b"); len(got) != 0 {
						t.Errorf("raw entries of a:b %s = %q; want none", when, got)
					}
					assertNamedIndexHolds(t, s, "a:c", liveRecords(t, s, ""))
				}
				withdrawn("after the replacement", s)
				if !r.drops {
					parentAnswers(t, s, liveRecords(t, s, "doc/"))
				}
				if err := s.Close(context.Background()); err != nil {
					t.Fatalf("Close: %v", err)
				}
				s = openReplaceStore(t, fs)
				withdrawn("after a reopen", s)
				// The name is free: a create builds it whole.
				mustApply(t, s, 40, createCmd("a:b", "n", ordered))
				for _, name := range sharers {
					assertNamedIndexHolds(t, s, name, liveRecords(t, s, ""))
				}
			})
		}
	}
}
