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

package database

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// TestReencryptStoreFiles_SrcDirMissing returns a ReencryptOpenError when the
// source directory cannot be read.
func TestReencryptStoreFiles_SrcDirMissing(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "ep-none/root-key")
	dstEnc := newKeyedEncryptor(t, "ep-keyed/root-key", "pw")
	_, err := ReencryptStoreFiles(context.Background(),
		filepath.Join(t.TempDir(), "does-not-exist"), srcEnc,
		filepath.Join(t.TempDir(), "dst"), dstEnc)
	var openErr *ReencryptOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("err = %v, want *ReencryptOpenError", err)
	}
}

// TestReencryptStoreFiles_CtxCancelled aborts with a ReencryptCopyError wrapping
// the context error when the context is already cancelled.
func TestReencryptStoreFiles_CtxCancelled(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "ep2-none/root-key")
	dstEnc := newKeyedEncryptor(t, "ep2-keyed/root-key", "pw")

	srcDir := filepath.Join(t.TempDir(), "store")
	mustMkdir(t, srcDir)
	mustWriteFile(t, filepath.Join(srcDir, "000001.sst"), "data")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := ReencryptStoreFiles(ctx, srcDir, srcEnc, filepath.Join(t.TempDir(), "dst"), dstEnc)
	var copyErr *ReencryptCopyError
	if !errors.As(err, &copyErr) {
		t.Fatalf("err = %v, want *ReencryptCopyError", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want wrapped context.Canceled", err)
	}
}

// TestReencryptStoreFiles_SkipsLOCK confirms a Pebble LOCK file is never copied
// (Pebble re-creates its own on open).
func TestReencryptStoreFiles_SkipsLOCK(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "ep3-none/root-key")
	dstEnc := newKeyedEncryptor(t, "ep3-keyed/root-key", "pw")

	srcDir := filepath.Join(t.TempDir(), "store")
	mustMkdir(t, srcDir)
	mustWriteFile(t, filepath.Join(srcDir, "LOCK"), "lockbytes")
	mustWriteFile(t, filepath.Join(srcDir, "CURRENT"), "plaintext-manifest-ptr")

	dstDir := filepath.Join(t.TempDir(), "dst")
	n, err := ReencryptStoreFiles(context.Background(), srcDir, srcEnc, dstDir, dstEnc)
	if err != nil {
		t.Fatalf("ReencryptStoreFiles: %v", err)
	}
	if n != 1 { // CURRENT copied, LOCK skipped
		t.Fatalf("copied %d files, want 1 (LOCK skipped)", n)
	}
	if _, serr := os.Stat(filepath.Join(dstDir, "LOCK")); !os.IsNotExist(serr) {
		t.Fatalf("LOCK must not be copied to the destination")
	}
}

// TestCopyFileRaw_SourceMissing covers the open-error path of copyFileRaw.
func TestCopyFileRaw_SourceMissing(t *testing.T) {
	err := copyFileRaw(filepath.Join(t.TempDir(), "nope"), filepath.Join(t.TempDir(), "out"))
	if err == nil {
		t.Fatal("copyFileRaw with a missing source must error")
	}
}

// TestCopyFileRaw_DestUnwritable covers the create-error path of copyFileRaw
// (destination parent directory does not exist).
func TestCopyFileRaw_DestUnwritable(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src")
	mustWriteFile(t, src, "x")
	err := copyFileRaw(src, filepath.Join(t.TempDir(), "missing-parent", "out"))
	if err == nil {
		t.Fatal("copyFileRaw with an unwritable destination must error")
	}
}

// TestReencryptPebbleStore_SrcMissing covers the source-open error path.
func TestReencryptPebbleStore_SrcMissing(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "pp-none/root-key")
	dstEnc := newKeyedEncryptor(t, "pp-keyed/root-key", "pw")
	_, err := ReencryptPebbleStore(context.Background(),
		filepath.Join(t.TempDir(), "nope"), srcEnc, filepath.Join(t.TempDir(), "dst"), dstEnc)
	var openErr *ReencryptOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("err = %v, want *ReencryptOpenError", err)
	}
}

// TestReencryptPebbleStore_CtxCancelled aborts the logical copy with a
// ReencryptCopyError wrapping the context error.
func TestReencryptPebbleStore_CtxCancelled(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "pp2-none/root-key")
	dstEnc := newKeyedEncryptor(t, "pp2-keyed/root-key", "pw")

	srcDir := filepath.Join(t.TempDir(), "store")
	writeStore(t, srcDir, srcEnc, map[string]string{"a": "1", "b": "2", "c": "3"})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := ReencryptPebbleStore(ctx, srcDir, srcEnc, filepath.Join(t.TempDir(), "dst"), dstEnc)
	var copyErr *ReencryptCopyError
	if !errors.As(err, &copyErr) {
		t.Fatalf("err = %v, want *ReencryptCopyError", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want wrapped context.Canceled", err)
	}
}

// TestVerifyReencryptedStore_SrcMissing covers the source-open error path of the
// post-copy verifier.
func TestVerifyReencryptedStore_SrcMissing(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "vv-none/root-key")
	dstEnc := newKeyedEncryptor(t, "vv-keyed/root-key", "pw")
	dstDir := filepath.Join(t.TempDir(), "dst")
	writeStore(t, dstDir, dstEnc, map[string]string{"a": "1"})
	err := VerifyReencryptedStore(context.Background(),
		filepath.Join(t.TempDir(), "nope"), srcEnc, dstDir, dstEnc)
	if err == nil {
		t.Fatal("VerifyReencryptedStore with a missing source must error")
	}
}

// TestRecodeFile_SourceMissing covers the srcFS.Open error path of recodeFile.
func TestRecodeFile_SourceMissing(t *testing.T) {
	srcEnc := newNoneEncryptor(t, "rc-none/root-key")
	dstEnc := newKeyedEncryptor(t, "rc-keyed/root-key", "pw")
	err := recodeFile(srcEnc.FS(), filepath.Join(t.TempDir(), "missing"),
		dstEnc.FS(), filepath.Join(t.TempDir(), "out"))
	if err == nil {
		t.Fatal("recodeFile with a missing source must error")
	}
}

// TestIsEncfsFile_Variants covers the too-short (EOF) and non-encfs branches.
func TestIsEncfsFile_Variants(t *testing.T) {
	short := filepath.Join(t.TempDir(), "short")
	mustWriteFile(t, short, "ab") // shorter than the magic
	if enc, err := isEncfsFile(short); err != nil || enc {
		t.Fatalf("isEncfsFile(short) = %v, %v; want false, nil", enc, err)
	}

	plain := filepath.Join(t.TempDir(), "plain")
	mustWriteFile(t, plain, "this is definitely not the encfs magic header")
	if enc, err := isEncfsFile(plain); err != nil || enc {
		t.Fatalf("isEncfsFile(plain) = %v, %v; want false, nil", enc, err)
	}

	if _, err := isEncfsFile(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("isEncfsFile(missing) must error")
	}
}

// TestSnapshotStageError_Message: the staging step and path are what tell an
// operator which half of a re-encryption failed and where to look, and neither
// was covered by a test.
func TestSnapshotStageError_Message(t *testing.T) {
	err := &SnapshotStageError{Op: "rename", Path: "/var/lib/qrdb/orders/snap-000123", Err: io.ErrUnexpectedEOF}
	want := "database: snapshot stage rename for /var/lib/qrdb/orders/snap-000123: unexpected EOF"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// TestSnapshotStageError_Unwrap: the cause must survive errors.Is so a caller
// can tell a disk-full stage failure from a permission one without matching
// on the message.
func TestSnapshotStageError_Unwrap(t *testing.T) {
	cause := io.ErrUnexpectedEOF
	err := &SnapshotStageError{Op: "commit", Path: "/tmp/x", Err: cause}
	if unwrapped := err.Unwrap(); unwrapped != cause {
		t.Errorf("Unwrap() = %v, want %v", unwrapped, cause)
	}
	if !errors.Is(err, cause) {
		t.Error("errors.Is must reach the cause through Unwrap")
	}
}
