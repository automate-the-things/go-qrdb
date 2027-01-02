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
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
)

// mustRecordPaths returns key's shard directory and record path in e,
// minting an encrypted store's record-name key if it has none, as a write
// would.
func mustRecordPaths(t testing.TB, e *Engine, key []byte) (dir, path string) {
	t.Helper()
	dir, path, err := e.recordPaths(key, true)
	if err != nil {
		t.Fatalf("recordPaths(%q): %v", key, err)
	}
	return dir, path
}

// identityEncryptor puts the engine in the encrypted posture over the bare
// file system, so a test can read the record-name key and recompute names
// without a barrier. It is a double for the posture alone: the barrier's
// ciphertext is proved in encrypted_test.go.
type identityEncryptor struct{}

func (identityEncryptor) Enabled() bool                   { return true }
func (identityEncryptor) Wrap(base filesys.FS) filesys.FS { return base }

var _ Encryptor = identityEncryptor{}

func openIdentityEncrypted(t *testing.T, dir string) *Engine {
	t.Helper()
	e, err := New(dir, WithEncryptor(identityEncryptor{}))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e
}

// readNameKey returns the record-name key file as it is stored: the header,
// then the key.
func readNameKey(t *testing.T, dir string) []byte {
	t.Helper()
	k, err := os.ReadFile(filepath.Join(dir, nameKeyFileName))
	if err != nil {
		t.Fatalf("read record-name key: %v", err)
	}
	return k
}

// writeNameKey puts data in place of dir's record-name key file.
func writeNameKey(t *testing.T, dir string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, nameKeyFileName), data, 0o600); err != nil {
		t.Fatalf("write record-name key: %v", err)
	}
}

// storedHeader is h as a file holds it.
func storedHeader(t *testing.T, h algparams.Header) []byte {
	t.Helper()
	b, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary(%+v): %v", h, err)
	}
	return b
}

// checkNameKeyRefused proves that neither a read nor a write is served under
// dir's record-name key file, and that each reports an error of type E.
func checkNameKeyRefused[E error](t *testing.T, dir string) {
	t.Helper()
	e := openIdentityEncrypted(t, dir)
	defer e.Close()
	key := []byte("k")
	ops := map[string]func() error{
		"Get":    func() error { _, err := e.Get(key); return err },
		"Exists": func() error { _, err := e.Exists(key); return err },
		"Set":    func() error { return e.Set(key, []byte("v")) },
		"Delete": func() error { return e.Delete(key) },
	}
	for name, op := range ops {
		err := op()
		if want, ok := errors.AsType[E](err); !ok {
			t.Errorf("%s = %v, want %T", name, err, want)
		} else if !strings.Contains(err.Error(), nameKeyFileName) {
			t.Errorf("%s = %q, does not name the key file", name, err)
		}
	}
}

func TestRecordNames_PlaintextIsBareSHA256(t *testing.T) {
	dir := memdir.TempDir(t)
	e, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer e.Close()
	key := []byte("plain/key")
	if err := e.Set(key, []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	_, path := mustRecordPaths(t, e, key)
	if got, want := filepath.Base(path), hashHex(key); got != want {
		t.Errorf("record name = %s, want SHA-256 %s", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, nameKeyFileName)); !os.IsNotExist(err) {
		t.Errorf("plaintext store has a record-name key file: stat err = %v", err)
	}
}

// TestRecordNameKey_HeaderSelectsMAC pins that the key file starts with a
// header naming the MAC, that a record is named by that MAC over the header
// and then its key, and that a header naming another algorithm is refused
// rather than read with the default.
func TestRecordNameKey_HeaderSelectsMAC(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	key := []byte("customer/0001/ssn")
	if err := e.Set(key, []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	stored := readNameKey(t, dir)
	h, storeKey, err := algparams.Parse(stored)
	if err != nil {
		t.Fatalf("Parse(record-name key file): %v", err)
	}
	if want := (algparams.Header{MAC: algparams.HMACSHA256}); h != want {
		t.Fatalf("header = %+v, want %+v", h, want)
	}
	if len(storeKey) != nameKeyLen {
		t.Fatalf("record-name key is %d bytes, want %d", len(storeKey), nameKeyLen)
	}
	header := stored[:len(stored)-len(storeKey)]
	nameOver := func(parts ...[]byte) string {
		mac := hmac.New(sha256.New, storeKey)
		for _, p := range parts {
			mac.Write(p)
		}
		return hex.EncodeToString(mac.Sum(nil))
	}
	want := nameOver(header, key)
	if _, err := os.Stat(filepath.Join(e.shardDir(want), want)); err != nil {
		t.Fatalf("no record at its HMAC name: %v", err)
	}
	for what, name := range map[string]string{
		"bare SHA-256":                 hashHex(key),
		"HMAC name without the header": nameOver(key),
	} {
		if _, err := os.Stat(filepath.Join(e.shardDir(name), name)); !os.IsNotExist(err) {
			t.Errorf("record found at its %s: stat err = %v", what, err)
		}
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	t.Run("UnknownMAC", func(t *testing.T) {
		writeNameKey(t, dir, bytes.Replace(stored, []byte(algparams.HMACSHA256), []byte("HMAC-SHA-000"), 1))
		checkNameKeyRefused[*algparams.UnsupportedAlgorithmError](t, dir)
	})
	t.Run("MACWithAEAD", func(t *testing.T) {
		both := storedHeader(t, algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256})
		writeNameKey(t, dir, append(both, storeKey...))
		checkNameKeyRefused[*algparams.MalformedHeaderError](t, dir)
	})
	t.Run("NoMAC", func(t *testing.T) {
		none := storedHeader(t, algparams.Header{AEAD: algparams.AES256GCM})
		writeNameKey(t, dir, append(none, storeKey...))
		checkNameKeyRefused[*algparams.MalformedHeaderError](t, dir)
	})
	t.Run("TagOfAnotherSize", func(t *testing.T) {
		for _, size := range []int{sha256.Size, sha512.Size} {
			if err := checkNameTagSize("a MAC", size); err != nil {
				t.Errorf("a %d-byte tag is refused: %v", size, err)
			}
		}
		if _, ok := errors.AsType[*algparams.MalformedHeaderError](checkNameTagSize("a MAC", sha512.Size384)); !ok {
			t.Error("a 48-byte tag is not refused with *MalformedHeaderError")
		}
	})
}

// TestRecordNameKey_NonDefaultMACSurvivesReopen: a store whose record names
// are made with a MAC that is not the default is served by an engine opened
// later, which mints with the default: by key, by List and by an iterator. The
// stored header says which MAC names a record, for what the later engine
// writes too.
func TestRecordNameKey_NonDefaultMACSurvivesReopen(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	e.algorithms = algparams.Selection{MAC: algparams.HMACSHA512}
	if err := e.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	b := e.Batch()
	if err := b.Set([]byte("b"), []byte("2")); err != nil {
		t.Fatalf("batch Set: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stored := readNameKey(t, dir)

	e = openIdentityEncrypted(t, dir)
	defer e.Close()
	if err := e.Set([]byte("c"), []byte("3")); err != nil {
		t.Fatalf("Set after reopen: %v", err)
	}
	if !bytes.Equal(readNameKey(t, dir), stored) {
		t.Fatal("the reopened store has another record-name key file")
	}
	h, storeKey, err := algparams.Parse(stored)
	if want := (algparams.Header{MAC: algparams.HMACSHA512}); err != nil || h != want {
		t.Fatalf("header = %+v, %v; want %+v", h, err, want)
	}

	want := map[string]string{"a": "1", "b": "2", "c": "3"}
	for key, value := range want {
		mac := hmac.New(sha512.New, storeKey)
		mac.Write(stored[:len(stored)-len(storeKey)])
		mac.Write([]byte(key))
		name := hex.EncodeToString(mac.Sum(nil))
		if _, err := os.Stat(filepath.Join(e.shardDir(name), name)); err != nil {
			t.Errorf("no record of %q at its HMAC-SHA-512 name: %v", key, err)
		}
		if got, err := e.Get([]byte(key)); err != nil || string(got) != value {
			t.Errorf("Get(%q) = %q, %v; want %q", key, got, err, value)
		}
	}
	keys, err := e.List(nil)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if got := string(bytes.Join(keys, nil)); got != "abc" {
		t.Errorf("List = %q, want a, b and c", keys)
	}
	it := e.NewIterator(&storage.IteratorOptions{})
	defer it.Close()
	seen := 0
	for ok := it.SeekToFirst(); ok; ok = it.Next() {
		if key := string(it.Key()); string(it.Value()) != want[key] {
			t.Errorf("iterator: %q = %q, want %q", key, it.Value(), want[key])
		}
		seen++
	}
	if err := it.Error(); err != nil || seen != len(want) {
		t.Errorf("iterator saw %d records, %v; want %d", seen, err, len(want))
	}
	if err := e.Delete([]byte("a")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if ok, err := e.Exists([]byte("a")); err != nil || ok {
		t.Errorf("Exists after Delete = %t, %v; want false", ok, err)
	}
}

// TestRecordNameKey_HeaderlessKeyFileRefused pins that a key file holding the
// bare key, as store format 4 wrote it, is never read as a key: not when its
// first byte happens to be the header's version either.
func TestRecordNameKey_HeaderlessKeyFileRefused(t *testing.T) {
	bare := bytes.Repeat([]byte{0xa5}, nameKeyLen)

	t.Run("NoHeader", func(t *testing.T) {
		dir := memdir.TempDir(t)
		writeStoreMarker(t, dir, formatMarker(atRestEncrypted))
		writeNameKey(t, dir, bare)
		checkNameKeyRefused[*algparams.MissingHeaderError](t, dir)
	})
	t.Run("Empty", func(t *testing.T) {
		dir := memdir.TempDir(t)
		writeStoreMarker(t, dir, formatMarker(atRestEncrypted))
		writeNameKey(t, dir, nil)
		checkNameKeyRefused[*algparams.MissingHeaderError](t, dir)
	})
	t.Run("FirstByteIsHeaderVersion", func(t *testing.T) {
		dir := memdir.TempDir(t)
		writeStoreMarker(t, dir, formatMarker(atRestEncrypted))
		writeNameKey(t, dir, append([]byte{1}, bare[1:]...))
		checkNameKeyRefused[*algparams.MalformedHeaderError](t, dir)
	})
	t.Run("Format4Store", func(t *testing.T) {
		dir := memdir.TempDir(t)
		writeStoreMarker(t, dir, "4/"+atRestEncrypted)
		writeNameKey(t, dir, bare)
		_, err := New(dir, WithEncryptor(identityEncryptor{}))
		mismatch, ok := errors.AsType[*FormatVersionMismatchError](err)
		if !ok {
			t.Fatalf("New = %v, want *FormatVersionMismatchError", err)
		}
		if mismatch.Found != "4" || mismatch.Want != formatVersion {
			t.Errorf("mismatch = %+v, want Found=4 Want=%s", mismatch, formatVersion)
		}
	})
}

// writeStoreMarker makes dir a store whose format marker is marker.
func writeStoreMarker(t *testing.T, dir, marker string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, formatMarkerFileName), []byte(marker), 0o600); err != nil {
		t.Fatalf("write format marker: %v", err)
	}
}

func TestRecordNames_KeyMintedOnceAndKeptAcrossReopen(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	for i := range 3 {
		if err := e.Set([]byte("k"+strconv.Itoa(i)), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	first := readNameKey(t, dir)
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	e = openIdentityEncrypted(t, dir)
	defer e.Close()
	if err := e.Set([]byte("k3"), []byte("v")); err != nil {
		t.Fatalf("Set after reopen: %v", err)
	}
	if !bytes.Equal(readNameKey(t, dir), first) {
		t.Fatal("record-name key changed across a reopen")
	}
	for i := range 4 {
		if v, err := e.Get([]byte("k" + strconv.Itoa(i))); err != nil || string(v) != "v" {
			t.Errorf("Get(k%d) = %q, %v; want \"v\"", i, v, err)
		}
	}
}

// TestRecordNames_ReadsWithoutKeyFindNothing pins that a store which has never
// been written answers every read as empty and mints no key: the key is
// written before the first record, so its absence means no record exists.
func TestRecordNames_ReadsWithoutKeyFindNothing(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	defer e.Close()
	key := []byte("absent")
	if v, err := e.Get(key); v != nil || err != nil {
		t.Errorf("Get = %q, %v; want nil, nil", v, err)
	}
	if ok, err := e.Exists(key); ok || err != nil {
		t.Errorf("Exists = %v, %v; want false, nil", ok, err)
	}
	if err := e.Delete(key); err != nil {
		t.Errorf("Delete = %v, want nil", err)
	}
	if _, err := os.Stat(filepath.Join(dir, nameKeyFileName)); !os.IsNotExist(err) {
		t.Errorf("a read minted the record-name key: stat err = %v", err)
	}
}

func TestRecordNames_WrongLengthKeyRefused(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	defer e.Close()
	header := storedHeader(t, algparams.Header{MAC: algparams.HMACSHA256})
	writeNameKey(t, dir, append(header, "short"...))
	ops := map[string]func() error{
		"Get": func() error { _, err := e.Get([]byte("k")); return err },
		"Set": func() error { return e.Set([]byte("k"), []byte("v")) },
	}
	for name, op := range ops {
		var lenErr *NameKeyLengthError
		if err := op(); !errors.As(err, &lenErr) {
			t.Errorf("%s = %v, want *NameKeyLengthError", name, err)
			continue
		}
		if lenErr.Len != len("short") || lenErr.Want != nameKeyLen || lenErr.Error() == "" {
			t.Errorf("%s error = %+v", name, lenErr)
		}
	}
}

// TestRecordNames_ParallelBatchMintsOneKey commits a first batch, whose
// point ops are applied in parallel, into a store with no key yet. Were two
// goroutines to mint keys, records named under the losing one would be lost
// after a reopen.
func TestRecordNames_ParallelBatchMintsOneKey(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	b := e.Batch()
	const n = 64
	for i := range n {
		if err := b.Set([]byte("batch/"+strconv.Itoa(i)), []byte(strconv.Itoa(i))); err != nil {
			t.Fatalf("batch Set: %v", err)
		}
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	e = openIdentityEncrypted(t, dir)
	defer e.Close()
	for i := range n {
		if v, err := e.Get([]byte("batch/" + strconv.Itoa(i))); err != nil || string(v) != strconv.Itoa(i) {
			t.Errorf("Get(batch/%d) = %q, %v", i, v, err)
		}
	}
}

func TestRecordNames_StrayTempKeyRemovedAtOpen(t *testing.T) {
	dir := memdir.TempDir(t)
	e := openIdentityEncrypted(t, dir)
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stray := filepath.Join(dir, tmpNamesPrefix+"crashed")
	if err := os.WriteFile(stray, []byte("partial"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	e = openIdentityEncrypted(t, dir)
	defer e.Close()
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Errorf("stray record-name key temp file survived open: stat err = %v", err)
	}
}
