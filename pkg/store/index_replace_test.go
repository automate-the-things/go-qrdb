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
	var stored []string
	for _, entry := range rawIndexEntries(t, s, "by_n") {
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
		t.Errorf("raw entries of by_n name %q; want %q", stored, want)
	}
	assertIndexAnswers(t, s, want)
}

// assertIndexAnswers fails unless a scan of by_n answers exactly the records
// want.
func assertIndexAnswers(t *testing.T, s *PebbleStateMachine, want []string) {
	t.Helper()
	got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"})
	if err != nil {
		t.Fatalf("scan of by_n: %v", err)
	}
	var answered []string
	for _, keys := range got.(map[string][][]byte) {
		for _, k := range keys {
			answered = append(answered, string(k))
		}
	}
	slices.Sort(answered)
	if !slices.Equal(answered, want) {
		t.Errorf("a scan of by_n answers %q; want %q", answered, want)
	}
}

// TestIndexReplace_DeleteRacesLegacyCreate applies a delete, a put and then a
// create without KeyOrderRecord in one Update, for each form of the delete
// and of the create, over a fresh name and over an index the create
// replaces. With KeyOrder the raw entries hold no deleted record, hold the
// put, and equal those of a second store that applied each command in an
// Update of its own. Without it they name the records committed before the
// Update, and equal those the merge-base create handler
// (mergeBaseHandleIndexCreate) leaves for the same Update.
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
				run := func(t *testing.T, opts protocol.IndexCreateOptions) {
					grouped, apart := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
					if !opts.KeyOrder {
						apart.updateHandlers[protocol.OpIndexCreate] = apart.mergeBaseHandleIndexCreate
					}
					leaseID := setUpReplaceStore(t, grouped, over.had)
					committed := liveRecords(t, grouped, opts.KeyPrefix)
					if other := setUpReplaceStore(t, apart, over.had); other != leaseID {
						t.Fatalf("the stores granted leases %d and %d; want one ID", leaseID, other)
					}
					var cmds [][]byte
					if d.cmd != nil {
						cmds = append(cmds, d.cmd(leaseID))
					}
					cmds = append(cmds, replacePut("doc/5"), replaceCreate(opts))

					reference := mustApplyApart
					if !opts.KeyOrder {
						reference = mustApply
					}
					got, ref := mustApply(t, grouped, 20, cmds...), reference(t, apart, 20, cmds...)
					if !reflect.DeepEqual(got, ref) {
						t.Errorf("results = %+v; the reference store's = %+v", got, ref)
					}
					want := liveRecords(t, grouped, opts.KeyPrefix)
					if slices.Contains(want, d.gone) || !slices.Contains(want, "doc/5") {
						t.Fatalf("live records = %q; want doc/5 and not %q", want, d.gone)
					}
					if !opts.KeyOrder {
						want = committed
					}
					assertIndexHolds(t, grouped, want)
					if got, ref := rawIndexEntries(t, grouped, "by_n"), rawIndexEntries(t, apart, "by_n"); !slices.Equal(got, ref) {
						t.Errorf("raw entries = %q; the reference store's = %q", got, ref)
					}
				}
				name := d.name + ", " + c.name + ", " + over.name
				t.Run(name, func(t *testing.T) { run(t, c.opts) })
				keyOrder := c.opts
				keyOrder.KeyOrder = true
				t.Run(name+", KeyOrder", func(t *testing.T) { run(t, keyOrder) })
			}
		}
	}
}

// TestIndexReplace_UnflaggedRescope applies a create without Rescope at
// another KeyPrefix than its index has. With the value type the index holds
// it changes nothing; with another it rebuilds the index at its own scope,
// from the records its Update leaves there with KeyOrder, and from the
// records committed before the Update without.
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
		s := openReplaceStore(t, vfs.NewMem())
		setUpReplaceStore(t, s, &protocol.IndexCreateOptions{KeyPrefix: "other/"})
		mustApply(t, s, 20, del, replacePut("doc/5"), replaceCreate(protocol.IndexCreateOptions{KeyPrefix: "doc/", Numeric: true}))
		if got := string(s.indexScopes["by_n"]); got != "doc/" {
			t.Errorf("scope after the create = %q; want doc/", got)
		}
		assertIndexHolds(t, s, []string{"doc/1", "doc/2", "doc/3", "doc/4"})
	})

	t.Run("another value type, KeyOrder", func(t *testing.T) {
		grouped, apart := openReplaceStore(t, vfs.NewMem()), openReplaceStore(t, vfs.NewMem())
		cmds := [][]byte{del, replacePut("doc/5"), replaceCreate(protocol.IndexCreateOptions{KeyPrefix: "doc/", Numeric: true, KeyOrder: true})}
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

// TestIndexReplace_NilBatchRefused applies each form of create and a drop
// with no apply batch: the command is refused with the typed error and the
// index stays as it was.
func TestIndexReplace_NilBatchRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  []byte
		drop bool
	}{
		{name: "no flag", cmd: replaceCreate(protocol.IndexCreateOptions{Numeric: true})},
		{name: "KeyOrder", cmd: replaceCreate(protocol.IndexCreateOptions{KeyOrder: true, KeyPrefix: "doc/", Rescope: true})},
		{name: "KeyOrder and KeyOrderRecord", cmd: replaceCreate(protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Catalog: true})},
		{name: "drop", cmd: mustEncode(protocol.EncodeIndexDrop("by_n")), drop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openReplaceStore(t, vfs.NewMem())
			setUpReplaceStore(t, s, &protocol.IndexCreateOptions{})
			before, held := rawIndexEntries(t, s, "by_n"), s.indexes["by_n"]
			cmd, err := protocol.DecodeCommand(tc.cmd)
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}
			handle := s.pebbleHandleIndexCreate
			if tc.drop {
				handle = s.pebbleHandleIndexDrop
			}
			_, _, err = handle(s, nil, cmd.Payload)
			var refused *indexBindError
			if !errors.As(err, &refused) || refused.Name != "by_n" {
				t.Errorf("command without a batch = %v; want an indexBindError for by_n", err)
			}
			if got := rawIndexEntries(t, s, "by_n"); !slices.Equal(got, before) {
				t.Errorf("raw entries after the refusal = %q; want %q", got, before)
			}
			if s.indexes["by_n"] != held {
				t.Error("the refusal replaced the published index")
			}
		})
	}
}

// withUpdateHooks runs chunk at each chunk a replacement commits and commit
// in place of an Update's own commit, until the returned func is called, and
// at the latest until the test ends, however it ends.
func withUpdateHooks(t *testing.T, chunk func(chunk, update *pebble.Batch), commit func(*pebble.Batch) error) (restore func()) {
	t.Helper()
	oldChunk, oldCommit := backfillChunkHook, commitPebbleBatch
	restore = func() { backfillChunkHook, commitPebbleBatch = oldChunk, oldCommit }
	t.Cleanup(restore)
	backfillChunkHook, commitPebbleBatch = chunk, commit
	return restore
}

// TestIndexReplace_HooksEndWithTheirTest leaves a test that set the Update
// hooks before it restored them: the next Update runs without them.
func TestIndexReplace_HooksEndWithTheirTest(t *testing.T) {
	commit := commitPebbleBatch
	defer func() { backfillChunkHook, commitPebbleBatch = nil, commit }()
	t.Run("ends early", func(t *testing.T) {
		withUpdateHooks(t, func(_, _ *pebble.Batch) {}, func(*pebble.Batch) error {
			return errors.New("injected commit failure")
		})
	})
	if backfillChunkHook != nil {
		t.Error("the chunk hook outlives the test that set it")
	}
	s := openReplaceStore(t, vfs.NewMem())
	if _, err := applyAll(t, s, 1, replacePut("doc/1")); err != nil {
		t.Errorf("Update after the test = %v; want the real commit", err)
	}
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
		// chunks counts the chunks the replacement commits ahead of the
		// Update, two entries to a chunk.
		chunks int
		// recorded replacements are published again by a reopen.
		recorded bool
	}{
		// The create replaces an ordered index, so it applies with KeyOrder
		// (indexdef.KeepTextEncoding) and reads the Update's batch.
		{name: "legacy", chunks: 3, want: []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"},
			cmd: replaceCreate(protocol.IndexCreateOptions{Numeric: true})},
		{name: "flagged rescope", chunks: 3, recorded: true, want: []string{"doc/1", "doc/3", "doc/4", "doc/5", "other/1"},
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

			// A crash leaves what was written to storage up to it. The chunks
			// commit without a sync, so the log is synced first: the copy
			// then holds every write made ahead of the Update.
			stopped := map[string]vfs.FS{}
			crash := func(step string) {
				if err := s.db.LogData(nil, pebble.Sync); err != nil {
					t.Errorf("sync the log at the %s: %v", step, err)
				}
				stopped[step] = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 100, RNG: rand.New(rand.NewPCG(1, 2))})
			}
			chunks := 0
			commitFailed := errors.New("injected commit failure")
			restore := withUpdateHooks(t, func(_, _ *pebble.Batch) {
				chunks++
				crash("crash at chunk " + string(rune('0'+chunks)))
			}, func(*pebble.Batch) error {
				crash("crash at the commit")
				return commitFailed
			})
			_, err := applyAll(t, s, 20, cmds...)
			restore()
			if !errors.Is(err, commitFailed) {
				t.Fatalf("Update with a failing commit = %v; want %v", err, commitFailed)
			}
			if chunks != tc.chunks {
				t.Fatalf("the replacement committed %d chunks; want %d", chunks, tc.chunks)
			}
			if err := s.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}
			stopped["failed commit"] = fs
			// One store for each chunk, one for the crash at the commit and
			// one for the commit that failed.
			if len(stopped) != tc.chunks+2 {
				t.Fatalf("the Update was stopped at %d steps; want %d", len(stopped), tc.chunks+2)
			}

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
