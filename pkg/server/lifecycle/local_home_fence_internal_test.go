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

package lifecycle

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// fenceRecordingStorage records the writes that reach the store under a
// fencedStorage. Every other method is the nil embedded interface: the tests
// call none of them.
type fenceRecordingStorage struct {
	storage.Storage

	ops []string
	err error
}

func (r *fenceRecordingStorage) Set(key, value []byte) error {
	r.ops = append(r.ops, "set "+string(key)+"="+string(value))
	return r.err
}

func (r *fenceRecordingStorage) Delete(key []byte) error {
	r.ops = append(r.ops, "delete "+string(key))
	return r.err
}

func (r *fenceRecordingStorage) DeleteRange(start, end []byte) error {
	r.ops = append(r.ops, "deleterange "+string(start)+".."+string(end))
	return r.err
}

func (r *fenceRecordingStorage) Batch() storage.Batch {
	return &fenceRecordingBatch{r: r}
}

type fenceRecordingBatch struct {
	storage.Batch
	r *fenceRecordingStorage
}

func (b *fenceRecordingBatch) Commit() error {
	b.r.ops = append(b.r.ops, "commit")
	return b.r.err
}

// TestFencedStorage_WritesPassUntilFenced drives each write of a memory
// home's store: before the fence every write reaches the store and its error
// is returned unchanged; after it every write is refused with
// ErrLocalHomeClosing naming the tenant, and none reaches the store.
func TestFencedStorage_WritesPassUntilFenced(t *testing.T) {
	writes := []struct {
		name string
		op   func(s *fencedStorage) error
		want string
	}{
		{"Set", func(s *fencedStorage) error { return s.Set([]byte("k"), []byte("v")) }, "set k=v"},
		{"Delete", func(s *fencedStorage) error { return s.Delete([]byte("k")) }, "delete k"},
		{"DeleteRange", func(s *fencedStorage) error { return s.DeleteRange([]byte("a"), []byte("z")) }, "deleterange a..z"},
		{"BatchCommit", func(s *fencedStorage) error { return s.Batch().Commit() }, "commit"},
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			rec := &fenceRecordingStorage{}
			s := &fencedStorage{Storage: rec, tenantID: "tenant-a"}

			if err := w.op(s); err != nil {
				t.Fatalf("%s before the fence: %v", w.name, err)
			}
			if len(rec.ops) != 1 || rec.ops[0] != w.want {
				t.Fatalf("%s before the fence reached the store as %q, want [%q]", w.name, rec.ops, w.want)
			}

			storeErr := errors.New("store refused")
			rec.err = storeErr
			if err := w.op(s); !errors.Is(err, storeErr) {
				t.Fatalf("%s store error = %v, want %v", w.name, err, storeErr)
			}

			s.fence()
			rec.ops = nil
			err := w.op(s)
			if !errors.Is(err, ErrLocalHomeClosing) || !errors.Is(err, homecoord.ErrHomeUnavailable) {
				t.Fatalf("%s after the fence = %v, want ErrLocalHomeClosing", w.name, err)
			}
			var homeErr *LocalTenantHomeError
			if !errors.As(err, &homeErr) || homeErr.TenantID != "tenant-a" {
				t.Fatalf("%s after the fence = %v, want a LocalTenantHomeError for tenant-a", w.name, err)
			}
			if len(rec.ops) != 0 {
				t.Fatalf("%s after the fence reached the store: %q", w.name, rec.ops)
			}
		})
	}
}

// TestDirExists_RefusesWhatIsNotADirectory drives each answer of dirExists: a
// missing directory is absent, a directory is present, a file in its place
// is refused, and a path under a file is refused with the stat error, not
// taken as absent.
func TestDirExists_RefusesWhatIsNotADirectory(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	if ok, err := dirExists(filepath.Join(root, "missing")); ok || err != nil {
		t.Fatalf("missing dir = %v, %v; want false, nil", ok, err)
	}
	if ok, err := dirExists(root); !ok || err != nil {
		t.Fatalf("dir = %v, %v; want true, nil", ok, err)
	}
	ok, err := dirExists(file)
	var pathErr *os.PathError
	if ok || !errors.As(err, &pathErr) || pathErr.Path != file {
		t.Fatalf("file = %v, %v; want false and a PathError naming %s", ok, err, file)
	}
	under := filepath.Join(file, "sub")
	ok, err = dirExists(under)
	if ok || err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path under a file = %v, %v; want false and the stat error", ok, err)
	}
}
