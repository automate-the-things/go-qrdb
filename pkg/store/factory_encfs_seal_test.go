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

package store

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
	"strings"
	"testing"

	sm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestCreateFuncWith_Encryptor_EveryFileEncrypted_SealedRecoveryTouchesNothing
// holds two sentences of E2 (docs/plans/923.md, Group 3) on the real path: a
// store built by NewMVCCCreateFuncWith or NewPebbleCreateFuncWith with
// WithEncryptor over a real seal.StorageBarrier writes every file through
// encfs.FS, and no file holds plaintext; and a recovery or an open that
// starts under the seal fails with a typed sealed error and leaves the
// store's directory byte for byte unchanged.
func TestCreateFuncWith_Encryptor_EveryFileEncrypted_SealedRecoveryTouchesNothing(t *testing.T) {
	families := []struct {
		name   string
		create func(enc *atrest.Encryptor) sm.CreateFunc
	}{
		{"mvcc", func(enc *atrest.Encryptor) sm.CreateFunc {
			return NewMVCCCreateFuncWith([]Option{WithEncryptor(enc)})
		}},
		{"pebble", func(enc *atrest.Encryptor) sm.CreateFunc {
			return NewPebbleCreateFuncWith([]Option{WithEncryptor(enc)})
		}},
	}
	const sentinel = "E2-SENTINEL-PLAINTEXT-VALUE"
	for _, fam := range families {
		t.Run(fam.name, func(t *testing.T) {
			ctx := context.Background()
			barrier := newFactorySealBarrier(t)
			create := fam.create(atrest.New(barrier))
			dir := filepath.Join(t.TempDir(), "sm")

			s := create(1, 1).(recoverer)
			if _, err := s.Open(ctx, dir, nil); err != nil {
				t.Fatalf("Open: %v", err)
			}
			for i, k := range []string{"e2/a", "e2/b", "e2/c"} {
				cmd, err := protocol.EncodeMVCCPut([]byte(k), []byte(sentinel), 0)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.Update(ctx, []sm.Entry{{Index: uint64(i + 1), Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
					t.Fatalf("Update %s: %v", k, err)
				}
			}
			snap := snapshotOf(t, s)
			if err := s.Close(ctx); err != nil {
				t.Fatalf("Close: %v", err)
			}
			assertEveryFileEncrypted(t, dir, sentinel)

			// A recovery that starts under the seal.
			s = create(1, 1).(recoverer)
			if _, err := s.Open(ctx, dir, nil); err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if err := barrier.Seal(); err != nil {
				t.Fatalf("Seal: %v", err)
			}
			// Pebble removes its obsolete files in the background after an
			// open; the seal refuses that too, so the directory stands still.
			before := storeDirImage(t, dir)
			if err := s.RecoverFromSnapshot(ctx, bytes.NewReader(snap), nil); !isTypedSealed(err) {
				t.Errorf("RecoverFromSnapshot under the seal = %v; want a typed sealed error", err)
			}
			if after := storeDirImage(t, dir); !bytes.Equal(before, after) {
				t.Errorf("a recovery under the seal changed the store's directory")
			}

			// An open that starts under the seal.
			other := create(1, 1).(recoverer)
			otherDir := filepath.Join(t.TempDir(), "sm")
			if err := os.MkdirAll(otherDir, 0o700); err != nil {
				t.Fatal(err)
			}
			otherBefore := storeDirImage(t, otherDir)
			if _, err := other.Open(ctx, otherDir, nil); !isTypedSealed(err) {
				t.Errorf("Open under the seal = %v; want a typed sealed error", err)
				_ = other.Close(ctx)
			}
			if after := storeDirImage(t, otherDir); !bytes.Equal(otherBefore, after) {
				t.Errorf("an open under the seal wrote to its directory")
			}

			if err := barrier.Unseal(ctx, seal.MustCredentials(ctx, []byte(factorySealPassphrase))); err != nil {
				t.Fatalf("Unseal: %v", err)
			}
			if err := s.Close(ctx); err != nil {
				t.Fatalf("Close after unseal: %v", err)
			}
			assertEveryFileEncrypted(t, dir, sentinel)
		})
	}
}

const factorySealPassphrase = "factory-encfs-seal-test-passphrase"

// newFactorySealBarrier is a real, initialized and unsealed StorageBarrier
// over an in-memory backend.
func newFactorySealBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(factorySealPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "factory-encfs-seal-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(factorySealPassphrase))
	if err := barrier.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if barrier.IsSealed() {
		if err := barrier.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	return barrier
}

func isTypedSealed(err error) bool {
	var pe *pebbleStorage.SealedError
	var ee *encfs.SealedError
	return errors.As(err, &pe) || errors.As(err, &ee) || errors.Is(err, seal.ErrSealed)
}

// assertEveryFileEncrypted fails unless every file under dir other than
// pebble's empty LOCK begins with the encfs header and none holds sentinel.
func assertEveryFileEncrypted(t *testing.T, dir, sentinel string) {
	t.Helper()
	n := 0
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		body, err := fs.ReadFile(os.DirFS(dir), filepath.ToSlash(rel))
		if err != nil {
			return err
		}
		if bytes.Contains(body, []byte(sentinel)) {
			t.Errorf("plaintext in %s", p)
		}
		if filepath.Base(p) == "LOCK" && len(body) == 0 {
			return nil
		}
		n++
		if !bytes.HasPrefix(body, []byte("QENC")) {
			t.Errorf("%s was not written through encfs (first bytes %q)", p, body[:min(len(body), 8)])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if n == 0 {
		t.Fatalf("no store files under %s", dir)
	}
}

// storeDirImage renders every entry under root with its mode and raw bytes.
func storeDirImage(t *testing.T, root string) []byte {
	t.Helper()
	var paths []string
	if err := filepath.WalkDir(root, func(p string, _ fs.DirEntry, err error) error {
		paths = append(paths, p)
		return err
	}); err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	sort.Strings(paths)
	var out strings.Builder
	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat %s: %v", p, err)
		}
		out.WriteString(p + " " + info.Mode().String() + "\n")
		if info.Mode().IsRegular() {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				t.Fatalf("rel %s: %v", p, err)
			}
			b, err := fs.ReadFile(os.DirFS(root), filepath.ToSlash(rel))
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			out.Write(b)
		}
	}
	return []byte(out.String())
}
