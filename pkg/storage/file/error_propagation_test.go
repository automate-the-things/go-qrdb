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

package file

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// ---------------------------------------------------------------------------
// Set — the second Set into an already-durable shard directory skips
// mkdirAllDurable (ensureShardDirDurable's memoization) and reaches
// os.CreateTemp directly, so this is the only way to fail CreateTemp without
// also failing the earlier mkdirAllDurable check.
// ---------------------------------------------------------------------------

// TestSet_CreateTempErrorPropagates checks Set's own os.CreateTemp error
// path, distinct from TestSet_MkdirAllError which fails one step earlier.
// The memoized shard directory is replaced by a regular file, so CreateTemp
// fails with ENOTDIR -- a fault no permission bit grants, so it holds when
// the suite runs as root.
func TestSet_CreateTempErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	key := []byte("k")
	if err := e.Set(key, []byte("v1")); err != nil {
		t.Fatalf("seed Set: %v", err)
	}
	shardDir, _ := mustRecordPaths(t, e, key)
	if err := os.RemoveAll(shardDir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(shardDir, []byte("blocker"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := e.Set(key, []byte("v2")); err == nil {
		t.Fatal("expected Set to fail creating a temp file under a shard path that is a file")
	}
}

// replaceRecordWithDirLink swaps key's record file for a symlink to a
// directory. The walks see a hash-named non-directory entry (they Lstat) and
// then fail reading it with EISDIR, which no permission bit grants -- the
// non-ENOENT read failure, reachable when the suite runs as root.
func replaceRecordWithDirLink(t *testing.T, e *Engine, key []byte) {
	t.Helper()
	_, path := mustRecordPaths(t, e, key)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(memdir.TempDir(t), path); err != nil {
		t.Fatal(err)
	}
}

// ---------------------------------------------------------------------------
// Get/List/iterator — all three decode a record file they found by name,
// and all three must propagate a non-ENOENT read failure or a corrupt
// record the same way.
// ---------------------------------------------------------------------------

// TestGet_DecodeRecordErrorPropagates checks Get's decodeRecord error path:
// a file sitting at the exact hash-named path a key resolves to, but whose
// content is too short to be a valid record.
func TestGet_DecodeRecordErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	key := []byte("corrupt")
	dir, path := mustRecordPaths(t, e, key)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte{0, 0}, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := e.Get(key); err == nil {
		t.Fatal("expected Get to fail decoding a corrupt record")
	}
}

// TestList_ReadFileErrorPropagates checks List's non-ENOENT os.ReadFile
// error path: the shard directory is listable, but the record entry cannot be
// read as a file.
func TestList_ReadFileErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	key := []byte("k")
	if err := e.Set(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	replaceRecordWithDirLink(t, e, key)

	_, err = e.List(nil)
	if err == nil {
		t.Fatal("expected List to fail reading a record that is a directory")
	}
	if os.IsNotExist(err) {
		t.Fatalf("List = %v, want a read error other than ENOENT", err)
	}
}

// TestList_DecodeRecordErrorPropagates checks List's decodeRecord error
// path via a corrupt record discovered during the shard walk.
func TestList_DecodeRecordErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	dir, path := mustRecordPaths(t, e, []byte("corrupt"))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte{0, 0}, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := e.List(nil); err == nil {
		t.Fatal("expected List to fail decoding a corrupt record")
	}
}

// TestIterator_ReadFileErrorPropagates is TestList_ReadFileErrorPropagates
// for the iterator's own load, surfaced through Error().
func TestIterator_ReadFileErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	key := []byte("k")
	if err := e.Set(key, []byte("v")); err != nil {
		t.Fatal(err)
	}
	replaceRecordWithDirLink(t, e, key)

	it := e.NewIterator(nil)
	defer func() { _ = it.Close() }()
	for it.SeekToFirst(); it.Valid(); it.Next() {
	}
	err = it.Error()
	if err == nil {
		t.Fatal("expected the iterator to report an error reading a record that is a directory")
	}
	if os.IsNotExist(err) {
		t.Fatalf("iterator error = %v, want a read error other than ENOENT", err)
	}
}

// TestIterator_DecodeRecordErrorPropagates is TestList_DecodeRecordErrorPropagates
// for the iterator's own load, surfaced through Error().
func TestIterator_DecodeRecordErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()

	dir, path := mustRecordPaths(t, e, []byte("corrupt"))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte{0, 0}, 0o600); err != nil {
		t.Fatal(err)
	}

	it := e.NewIterator(nil)
	defer func() { _ = it.Close() }()
	for it.SeekToFirst(); it.Valid(); it.Next() {
	}
	if err := it.Error(); err == nil {
		t.Fatal("expected the iterator to report a corrupt-record error")
	}
}

// ---------------------------------------------------------------------------
// New — cleanupTempSetFiles's own error must propagate through New's wrapping
// check, not merely through a direct call to cleanupTempSetFiles.
// ---------------------------------------------------------------------------

// TestNew_CleanupTempSetFilesErrorPropagates checks New's own error check
// around cleanupTempSetFiles, on a SECOND Open of an already-initialised
// directory whose shard directory has since become unreadable.
func TestNew_CleanupTempSetFilesErrorPropagates(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root: permission denial cannot be exercised")
	}
	dir := memdir.TempDir(t)
	e, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}

	shardDir, _ := mustRecordPaths(t, e, []byte("k"))
	if err := os.MkdirAll(shardDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stray := filepath.Join(shardDir, ".tmp-set-stray")
	if err := os.WriteFile(stray, []byte("leftover"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shardDir, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(shardDir, 0o700) }) // #nosec G302 -- restores the mode memdir.TempDir(t) needs to remove the directory; not a secret file's mode

	if _, err := New(dir); err == nil {
		t.Fatal("expected New to fail cleaning up temp set files in an unreadable shard directory")
	}
}

// ---------------------------------------------------------------------------
// ensureFormatMarker/recoverJournal — called directly on a bare *Engine, the
// same white-box pattern the package's other direct-call tests already use,
// to reach their OWN os.ReadDir failure distinctly from New's earlier calls
// that would otherwise fail first.
// ---------------------------------------------------------------------------

// regularFileRoot returns the path of a regular file, for an engine root that
// os.ReadDir and os.CreateTemp refuse with ENOTDIR -- a fault no permission
// bit grants, so it holds when the suite runs as root.
func regularFileRoot(t *testing.T) string {
	t.Helper()
	path := filepath.Join(memdir.TempDir(t), "not-a-directory")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestEnsureFormatMarker_ReadDirErrorPropagates checks ensureFormatMarker's
// first os.ReadDir error path.
func TestEnsureFormatMarker_ReadDirErrorPropagates(t *testing.T) {
	e := &Engine{dir: regularFileRoot(t), fs: filesys.Default, atRest: atRestPlaintext}
	err := e.ensureFormatMarker()
	if err == nil {
		t.Fatal("expected an error reading an engine root that is a file")
	}
	if os.IsNotExist(err) {
		t.Fatalf("ensureFormatMarker = %v, want a read error other than ENOENT", err)
	}
}

// TestRecoverJournal_ReadDirErrorPropagates checks recoverJournal's own
// os.ReadDir error path.
func TestRecoverJournal_ReadDirErrorPropagates(t *testing.T) {
	e := &Engine{dir: regularFileRoot(t), fs: filesys.Default, atRest: atRestPlaintext}
	err := e.recoverJournal()
	if err == nil {
		t.Fatal("expected an error reading an engine root that is a file")
	}
	if os.IsNotExist(err) {
		t.Fatalf("recoverJournal = %v, want a read error other than ENOENT", err)
	}
}

// TestRecoverJournal_ReadFileErrorPropagates checks recoverJournal's
// non-ENOENT os.ReadFile error path: the engine root is listable, but the
// committed journal path is a directory and cannot be read as a file.
func TestRecoverJournal_ReadFileErrorPropagates(t *testing.T) {
	dir := memdir.TempDir(t)
	if err := os.Mkdir(filepath.Join(dir, journalFileName), 0o700); err != nil {
		t.Fatal(err)
	}

	e := &Engine{dir: dir, fs: filesys.Default, atRest: atRestPlaintext}
	err := e.recoverJournal()
	if err == nil {
		t.Fatal("expected an error reading a journal that is a directory")
	}
	if os.IsNotExist(err) {
		t.Fatalf("recoverJournal = %v, want a read error other than ENOENT", err)
	}
}

// TestRecoverJournal_ApplyBufferedOpsErrorPropagates checks recoverJournal's
// applyBufferedOps error path: a committed journal whose single op is a Set
// with an empty key, which checkKey refuses deterministically.
func TestRecoverJournal_ApplyBufferedOpsErrorPropagates(t *testing.T) {
	dir := memdir.TempDir(t)
	ops := []storage.BufferedOp{{Key: []byte{}, Value: []byte("v")}}
	if err := os.WriteFile(filepath.Join(dir, journalFileName), encodeJournal(ops), 0o600); err != nil {
		t.Fatal(err)
	}

	e := &Engine{dir: dir, fs: filesys.Default, atRest: atRestPlaintext}
	if err := e.recoverJournal(); err == nil {
		t.Fatal("expected the empty-key refusal from applyBufferedOps to propagate")
	}
}

// ---------------------------------------------------------------------------
// decodeJournal — TestDecodeJournal_RejectsGarbage only reaches the header
// check (missing/short magic). None of those cases are long enough to enter
// the per-record loop, so every truncation INSIDE a record, and the
// unknown-tag refusal, are tested here.
// ---------------------------------------------------------------------------

func sealedJournalBody(body []byte) []byte {
	var sum [4]byte
	binary.BigEndian.PutUint32(sum[:], crc32.Checksum(body, castagnoli))
	return append(append([]byte{}, body...), sum[:]...)
}

func TestDecodeJournal_RejectsTruncatedRecords(t *testing.T) {
	be32 := func(v uint32) []byte {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return b[:]
	}

	cases := map[string][]byte{
		"truncated key length": append(
			append([]byte(journalMagic), journalOpSet),
			0, 0, // 2 bytes, short of the 4-byte key-length field
		),
		"truncated key": append(
			append(append([]byte(journalMagic), journalOpSet), be32(10)...),
			[]byte("abc")..., // 3 bytes, short of the declared 10-byte key
		),
		"truncated value length": append(
			append(append(append([]byte(journalMagic), journalOpSet), be32(1)...), 'k'),
			0, 0, // 2 bytes, short of the 4-byte value-length field
		),
		"truncated value": append(
			append(append(append([]byte(journalMagic), journalOpSet), be32(1)...), 'k'),
			append(be32(5), []byte("ab")...)..., // 2 bytes, short of the declared 5-byte value
		),
		"unknown record tag": append(
			append(append([]byte(journalMagic), byte(99)), be32(1)...),
			'k',
		),
	}

	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeJournal(sealedJournalBody(body)); err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// commitBufferedOps — the journal-write failure path, reached only through a
// real Batch.Commit whose filesystem refuses to create the journal.
// ---------------------------------------------------------------------------

// errCreateRefused is what createRefusingFS returns from Create.
var errCreateRefused = errors.New("create refused")

// createRefusingFS is a filesys.FS that refuses every Create and passes every
// other operation through. A commit reads the journal left by a crashed
// commit before it writes its own, so the fault has to spare reads: a root
// that is not a directory fails that read first and never reaches the write.
type createRefusingFS struct{ filesys.FS }

// Create refuses the file.
func (createRefusingFS) Create(string) (filesys.File, error) {
	return nil, errCreateRefused
}

// TestCommitBufferedOps_WriteJournalErrorPropagates checks commitBufferedOps'
// own error return when writeJournal fails, distinct from
// TestWriteJournal_CreateTempErrorPropagates which calls writeJournal
// directly rather than through a batch commit.
func TestCommitBufferedOps_WriteJournalErrorPropagates(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = e.Close() }()
	e.fs = createRefusingFS{FS: e.fs}

	b := e.Batch()
	if err := b.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	err = b.Commit()
	var jwe *JournalWriteError
	if !errors.As(err, &jwe) || !errors.Is(err, errCreateRefused) {
		t.Fatalf("Commit = %v, want *JournalWriteError wrapping the refused create", err)
	}
}
