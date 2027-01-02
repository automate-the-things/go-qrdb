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

package encfs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// newTestBarrier opens a StorageBarrier at epoch 1.
func newTestBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("encfs-retire-test"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// dirEpochs names the epoch of every file in dir with a complete header.
func dirEpochs(dir string) seal.EpochSource {
	return func(_ context.Context, needed func(uint64)) error {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			f, err := os.Open(filepath.Join(dir, entry.Name()))
			if err != nil {
				return err
			}
			epoch, err := HeaderEpoch(f)
			_ = f.Close()
			if err == nil {
				needed(epoch)
			}
		}
		return nil
	}
}

func rotateBarrier(t *testing.T, b *seal.StorageBarrier) {
	t.Helper()
	if _, err := b.EpochBarrier().Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
}

func wantRetired(t *testing.T, b *seal.StorageBarrier, dir string, want int) {
	t.Helper()
	if n, err := b.RetireUnreferencedEpochs(context.Background(), dirEpochs(dir)); err != nil || n != want {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want (%d, nil)", n, err, want)
	}
}

// TestRetireEpoch_DeletedFile creates a file in each layout, rotates, and
// retires. The epoch stays for as long as the file exists and goes once it is
// deleted, without a restart.
func TestRetireEpoch_DeletedFile(t *testing.T) {
	for _, name := range []string{"000001.sst", "000001.log"} {
		for _, open := range []string{"Create", "OpenReadWrite"} {
			t.Run(open+" "+name, func(t *testing.T) {
				b := newTestBarrier(t)
				dir := t.TempDir()
				path := filepath.Join(dir, name)
				fsys := New(filesys.Default, b)
				create := fsys.Create
				if open == "OpenReadWrite" {
					create = fsys.OpenReadWrite
				}
				f, err := create(path)
				if err != nil {
					t.Fatalf("%s: %v", open, err)
				}
				if _, err := f.Write([]byte("payload")); err != nil {
					t.Fatalf("Write: %v", err)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				rotateBarrier(t, b)

				wantRetired(t, b, dir, 0)
				r, err := fsys.Open(path)
				if err != nil {
					t.Fatalf("Open after a retirement: %v", err)
				}
				got, err := io.ReadAll(r)
				_ = r.Close()
				if err != nil || string(got) != "payload" {
					t.Fatalf("read = (%q, %v), want the payload", got, err)
				}

				if err := fsys.Remove(path); err != nil {
					t.Fatalf("Remove: %v", err)
				}
				wantRetired(t, b, dir, 1)
			})
		}
	}
}

// TestRetireEpoch_HeaderNeverStored covers each way a fresh header is dropped
// or replaced: none may hold its epoch until a restart.
// headerWriteFS runs onWrite before each write to a file it creates.
type headerWriteFS struct {
	filesys.FS
	onWrite func()
}

func (h headerWriteFS) Create(name string) (filesys.File, error) {
	f, err := h.FS.Create(name)
	return headerWriteFile{f, h.onWrite}, err
}

type headerWriteFile struct {
	filesys.File
	onWrite func()
}

func (f headerWriteFile) Write(p []byte) (int, error) {
	f.onWrite()
	return f.File.Write(p)
}

func (f headerWriteFile) WriteAt(p []byte, off int64) (int, error) {
	f.onWrite()
	return f.File.WriteAt(p, off)
}

// TestRetireEpoch_HeaderWritePending rotates and retires while a new file's DEK
// is wrapped and its header is not yet written. No file names the epoch then,
// and it must stay: the header is about to be.
func TestRetireEpoch_HeaderWritePending(t *testing.T) {
	for _, name := range []string{"000001.sst", "000001.log"} {
		t.Run(name, func(t *testing.T) {
			b := newTestBarrier(t)
			dir := t.TempDir()
			path := filepath.Join(dir, name)
			pending := 0
			fsys := New(headerWriteFS{FS: filesys.Default, onWrite: func() {
				if pending++; pending == 1 {
					rotateBarrier(t, b)
				}
				wantRetired(t, b, dir, 0)
			}}, b)
			f, err := fsys.Create(path)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if pending == 0 {
				t.Fatal("no retirement ran before the header was written")
			}

			// The header is written and names the epoch itself.
			wantRetired(t, b, dir, 0)
			r, err := New(filesys.Default, b).Open(path)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			_ = r.Close()
			if err := os.Remove(path); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			wantRetired(t, b, dir, 1)
		})
	}
}

func TestRetireEpoch_HeaderNeverStored(t *testing.T) {
	// torn writes a log cut inside its header while Create ran.
	torn := func(t *testing.T, b *seal.StorageBarrier, dir string) string {
		path := filepath.Join(dir, "000002.log")
		if err := os.WriteFile(path, pendingHeaderBytes(t, b, "000002.log")[:fixedHeaderSize], 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		return path
	}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, b *seal.StorageBarrier, dir string)
	}{
		{"file not created", func(t *testing.T, b *seal.StorageBarrier, dir string) {
			if _, err := New(filesys.Default, b).Create(filepath.Join(dir, "none", "1.sst")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("Create = %v, want %v", err, os.ErrNotExist)
			}
		}},
		{"header not written", func(t *testing.T, b *seal.StorageBarrier, dir string) {
			h, err := newHeader(b)
			if err != nil {
				t.Fatalf("newHeader: %v", err)
			}
			base, err := filesys.Default.Create(filepath.Join(dir, "1.sst"))
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			defer func() { _ = base.Close() }()
			if _, err := newWriteFile(failWriteFile{base}, h); !errors.Is(err, errInjected) {
				t.Fatalf("newWriteFile = %v, want %v", err, errInjected)
			}
		}},
		{"torn log read", func(t *testing.T, b *seal.StorageBarrier, dir string) {
			f, err := New(filesys.Default, b).Open(torn(t, b, dir))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			_ = f.Close()
		}},
		{"torn log written", func(t *testing.T, b *seal.StorageBarrier, dir string) {
			path := torn(t, b, dir)
			f, err := New(filesys.Default, b).OpenReadWrite(path)
			if err != nil {
				t.Fatalf("OpenReadWrite: %v", err)
			}
			_ = f.Close()
			rotateBarrier(t, b)
			wantRetired(t, b, dir, 0)
			if err := os.Remove(path); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBarrier(t)
			dir := t.TempDir()
			tc.run(t, b, dir)
			if b.EpochBarrier().CurrentEpoch() == 1 {
				rotateBarrier(t, b)
			}
			wantRetired(t, b, dir, 1)
		})
	}
}

// openedFS runs onOpen once a file is open and before its header is read.
type openedFS struct {
	filesys.FS
	onOpen func()
}

func (o openedFS) Open(name string) (filesys.File, error) {
	f, err := o.FS.Open(name)
	o.onOpen()
	return f, err
}

func (o openedFS) OpenReadWrite(name string) (filesys.File, error) {
	f, err := o.FS.OpenReadWrite(name)
	o.onOpen()
	return f, err
}

// TestRetireEpoch_OpenBeforeHeaderIsRead deletes a file, and retires, while an
// open has the file and has not unwrapped its DEK. The open must succeed.
func TestRetireEpoch_OpenBeforeHeaderIsRead(t *testing.T) {
	for _, open := range []string{"Open", "OpenReadWrite"} {
		t.Run(open, func(t *testing.T) {
			b := newTestBarrier(t)
			dir := t.TempDir()
			path := filepath.Join(dir, "1.sst")
			f, err := New(filesys.Default, b).Create(path)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			if _, err := f.Write([]byte("payload")); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			rotateBarrier(t, b)

			fsys := New(openedFS{FS: filesys.Default, onOpen: func() {
				if err := os.Remove(path); err != nil {
					t.Errorf("Remove: %v", err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				if n, err := b.RetireUnreferencedEpochs(ctx, dirEpochs(dir)); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("retire during an open = (%d, %v), want (0, %v)", n, err, context.DeadlineExceeded)
				}
			}}, b)
			opener := fsys.Open
			if open == "OpenReadWrite" {
				opener = fsys.OpenReadWrite
			}
			got, err := opener(path)
			if err != nil {
				t.Fatalf("%s lost its epoch: %v", open, err)
			}
			_ = got.Close()
			wantRetired(t, b, dir, 1)
		})
	}
}
