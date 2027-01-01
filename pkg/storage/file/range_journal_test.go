// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package file

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// recordFaultFS fails the creation of every record's temp file, so a commit
// publishes its journal and then fails to apply its writes.
type recordFaultFS struct {
	filesys.FS
}

// Create refuses a record's temp file and passes every other file through.
func (fs recordFaultFS) Create(name string) (filesys.File, error) {
	if strings.HasPrefix(filepath.Base(name), tmpSetPrefix) {
		return nil, errFileFault
	}
	return fs.FS.Create(name)
}

// requireNoJournal fails the test when a commit journal is left in dir.
func requireNoJournal(t *testing.T, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, journalFileName)); !os.IsNotExist(err) {
		t.Fatalf("stat journal = %v, want no journal left", err)
	}
}

// TestJournal_ReplaysRangeDelete pins that replaying a commit whose apply
// failed removes every key of its range delete, the ones the batch wrote
// before it included, and not only the range's first key (go-qrdb#3137).
func TestJournal_ReplaysRangeDelete(t *testing.T) {
	cases := map[string]struct {
		replay func(t *testing.T, e *Engine) *Engine
		want   []string
	}{
		"reopen": {
			replay: func(t *testing.T, e *Engine) *Engine {
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := New(e.dir)
				if err != nil {
					t.Fatalf("New over the pending journal: %v", err)
				}
				return reopened
			},
			want: []string{"z"},
		},
		"next Set": {
			replay: func(t *testing.T, e *Engine) *Engine {
				seedKeys(t, e, "zz")
				return e
			},
			want: []string{"z", "zz"},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := memdir.TempDir(t)
			e, err := New(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = e.Close() }()
			seedKeys(t, e, "a", "b", "z")

			b := e.Batch()
			for _, err := range []error{
				b.Set([]byte("c"), []byte("batch")),
				b.Set([]byte("z"), []byte("batch")),
				b.DeleteRange([]byte("a"), []byte("z")),
			} {
				if err != nil {
					t.Fatal(err)
				}
			}
			healthy := e.fs
			e.fs = recordFaultFS{FS: healthy}
			if err := b.Commit(); !errors.Is(err, errFileFault) {
				t.Fatalf("Commit = %v, want the injected record fault", err)
			}
			e.fs = healthy

			replayed := tc.replay(t, e)
			defer func() { _ = replayed.Close() }()
			if got := listStrings(t, replayed); !slices.Equal(got, tc.want) {
				t.Fatalf("keys after the replay = %q, want %q", got, tc.want)
			}
			if got, err := replayed.Get([]byte("z")); err != nil || string(got) != "batch" {
				t.Fatalf("Get(z) = %q, %v; want the batch's value", got, err)
			}
			requireNoJournal(t, dir)
		})
	}
}

// TestCommit_RangeDeleteAppliesInOrder checks the direct commit against the
// order of its operations: a range delete removes the keys written before it
// and keeps the ones written after it.
func TestCommit_RangeDeleteAppliesInOrder(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	seedKeys(t, e, "a", "b", "c", "d", "x", "y")

	b := e.Batch()
	for _, err := range []error{
		b.Set([]byte("bb"), []byte("earlier")),
		b.Delete([]byte("c")),
		b.DeleteRange([]byte("b"), []byte("d")),
		b.Set([]byte("b"), []byte("later")),
		b.Set([]byte("xx"), []byte("earlier")),
		b.DeleteRange([]byte("x"), nil),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got, want := listStrings(t, e), []string{"a", "b", "d"}; !slices.Equal(got, want) {
		t.Fatalf("keys after the commit = %q, want %q", got, want)
	}
	if got, err := e.Get([]byte("b")); err != nil || string(got) != "later" {
		t.Fatalf("Get(b) = %q, %v; want the write after the range delete", got, err)
	}
}

// TestCommit_RangeDeleteRefusedBeforeJournal covers the two refusals a range
// delete can meet before the journal is published: the listing failing and an
// inverted range. Neither may leave a journal or apply part of the batch.
func TestCommit_RangeDeleteRefusedBeforeJournal(t *testing.T) {
	cases := map[string]struct {
		start, end string
		breakList  bool
		want       error
	}{
		"listing fails":  {start: "a", end: "z", breakList: true, want: syscall.EISDIR},
		"inverted range": {start: "z", end: "a", want: storage.ErrInvalidRange},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			dir := memdir.TempDir(t)
			e, err := New(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = e.Close() }()
			seedKeys(t, e, "a", "m")
			if tc.breakList {
				replaceRecordWithDirLink(t, e, []byte("m"))
			}

			err = e.commitBufferedOps([]storage.BufferedOp{
				{Key: []byte("new"), Value: []byte("v")},
				{Key: []byte(tc.start), RangeEnd: []byte(tc.end), Deleted: true, Range: true},
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("commitBufferedOps = %v, want %v", err, tc.want)
			}
			requireNoJournal(t, dir)
			for key, want := range map[string]bool{"a": true, "new": false} {
				if got, err := e.Exists([]byte(key)); err != nil || got != want {
					t.Fatalf("Exists(%s) = %v, %v; want %v", key, got, err, want)
				}
			}
		})
	}
}
