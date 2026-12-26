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

package encfs_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
)

// TestEncFS_SealedBarrier_EveryOperationRefused (docs/plans/923.md, Group 3,
// E2): a real encfs.FS over a temporary directory, keyed by a real
// seal.StorageBarrier through atrest. Once the barrier is sealed, Create,
// Open, OpenReadWrite, Rename, Remove, RemoveAll, Link, MkdirAll and List
// each return *encfs.SealedError, and the directory is byte for byte
// unchanged.
func TestEncFS_SealedBarrier_EveryOperationRefused(t *testing.T) {
	ctx := context.Background()
	creds := seal.MustCredentials(ctx, []byte("encfs-every-op-passphrase"))
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("encfs-every-op-passphrase"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "encfs-every-op-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := barrier.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if barrier.IsSealed() {
		if err := barrier.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	efs := atrest.New(barrier).Wrap(filesys.Default)
	if _, ok := efs.(*encfs.FS); !ok {
		t.Fatalf("atrest.Wrap = %T; want *encfs.FS", efs)
	}

	dir := t.TempDir()
	at := func(name string) string { return filepath.Join(dir, name) }
	if err := efs.MkdirAll(at("sub"), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	for _, name := range []string{"data", "sub/inner", "000001.log"} {
		f, err := efs.Create(at(name))
		if err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
		if _, err := f.Write([]byte("secret contents of " + name)); err != nil {
			t.Fatalf("Write %s: %v", name, err)
		}
		if err := f.Sync(); err != nil {
			t.Fatalf("Sync %s: %v", name, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close %s: %v", name, err)
		}
	}
	before := treeImage(t, dir)

	if err := barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	ops := []struct {
		name string
		run  func() error
	}{
		{"Create new", func() error { return closeIf(efs.Create(at("new"))) }},
		{"Create over existing", func() error { return closeIf(efs.Create(at("data"))) }},
		{"Create log", func() error { return closeIf(efs.Create(at("000002.log"))) }},
		{"Open", func() error { return closeIf(efs.Open(at("data"))) }},
		{"Open absent", func() error { return closeIf(efs.Open(at("absent"))) }},
		{"Open log", func() error { return closeIf(efs.Open(at("000001.log"))) }},
		{"OpenReadWrite", func() error { return closeIf(efs.OpenReadWrite(at("data"))) }},
		{"OpenReadWrite new", func() error { return closeIf(efs.OpenReadWrite(at("fresh"))) }},
		{"Rename", func() error { return efs.Rename(at("data"), at("moved")) }},
		{"Remove", func() error { return efs.Remove(at("data")) }},
		{"RemoveAll", func() error { return efs.RemoveAll(at("sub")) }},
		{"Link", func() error { return efs.Link(at("data"), at("linked")) }},
		{"MkdirAll", func() error { return efs.MkdirAll(at("made/deep"), 0o700) }},
		{"List", func() error { _, err := efs.List(dir); return err }},
	}
	for _, op := range ops {
		var sealed *encfs.SealedError
		if err := op.run(); !errors.As(err, &sealed) {
			t.Errorf("%s under a sealed barrier = %v; want *encfs.SealedError", op.name, err)
		}
	}
	if after := treeImage(t, dir); !bytes.Equal(before, after) {
		t.Fatalf("directory changed under the seal:\nbefore:\n%s\nafter:\n%s", before, after)
	}

	// Unsealed again, the same FS reads every file back.
	if err := barrier.Unseal(ctx, creds); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	f, err := efs.Open(at("data"))
	if err != nil {
		t.Fatalf("Open after unseal: %v", err)
	}
	defer func() { _ = f.Close() }()
	got := make([]byte, len("secret contents of data"))
	if _, err := f.ReadAt(got, 0); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("ReadAt after unseal: %v", err)
	}
	if string(got) != "secret contents of data" {
		t.Fatalf("data after unseal = %q", got)
	}
}

func closeIf(f filesys.File, err error) error {
	if f != nil {
		_ = f.Close()
	}
	return err
}

// treeImage renders every entry under root, its mode, size and raw bytes,
// in path order.
func treeImage(t *testing.T, root string) []byte {
	t.Helper()
	var paths []string
	err := filepath.WalkDir(root, func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	sort.Strings(paths)
	var out bytes.Buffer
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat %s: %v", p, err)
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			t.Fatalf("rel %s: %v", p, err)
		}
		out.WriteString(rel + " " + info.Mode().String() + "\n")
		if info.Mode().IsRegular() {
			b, err := fs.ReadFile(os.DirFS(root), filepath.ToSlash(rel))
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			out.Write(b)
			out.WriteString("\n")
		}
	}
	return out.Bytes()
}
