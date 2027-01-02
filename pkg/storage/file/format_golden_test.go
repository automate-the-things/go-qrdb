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
	"encoding/hex"
	"fmt"
	"path"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The file engine's golden fixtures:
//
//   - file-store.v<formatVersion>.tar is a plaintext data directory as the
//     engine writes it (the format marker and one record file per key, under
//     its two-level shard path), packed by formatgolden.PackDir without the
//     lock file.
//   - file-store-encrypted.v<formatVersion>.tar is the same directory in the
//     encrypted posture, with its record-name key file. It is written through
//     identityEncryptor, so it holds what the engine hands the encrypting file
//     system; that file system's own format has its fixtures in pkg/seal/encfs.
//   - file-journal.v1.bin is a commit journal image (QRDBFJ1).
const (
	fileStoreFormat         = "file-store"
	fileStoreVersionConst   = "file.formatVersion"
	fileJournalFormat       = "file-journal"
	fileJournalVersionConst = "file.journalMagic (QRDBFJ1)"
	fileJournalVersion      = 1
)

// goldenFileRecords are the keys and values the data-directory fixture holds:
// an ordinary key, an empty value and a binary key.
var goldenFileRecords = []struct{ key, value string }{
	{"orders/42", "{\"total\":1999}"},
	{"empty", ""},
	{"bin\x00\xff", "\x01\x02\x03"},
}

// goldenFileStore is one posture's data-directory fixture.
type goldenFileStore struct {
	format string
	atRest string
	opts   []Option
	// nameKey is the record-name key the store is given in place of a random
	// one; nil in a plaintext store, which has none.
	nameKey []byte
}

var goldenFileStores = []goldenFileStore{
	{format: fileStoreFormat, atRest: atRestPlaintext},
	{
		format: fileStoreFormat + "-encrypted", atRest: atRestEncrypted,
		opts: []Option{WithEncryptor(identityEncryptor{})}, nameKey: bytes.Repeat([]byte{0x5a}, nameKeyLen),
	},
}

// goldenJournalOps is the batch the journal fixture records: two sets and a
// delete.
var goldenJournalOps = []storage.BufferedOp{
	{Key: []byte("orders/42"), Value: []byte("{\"total\":1999}")},
	{Key: []byte("orders/43"), Deleted: true},
	{Key: []byte("empty"), Value: []byte{}},
}

func fileStoreVersion(t *testing.T) uint64 {
	t.Helper()
	v, err := strconv.ParseUint(formatVersion, 10, 64)
	if err != nil {
		t.Fatalf("formatVersion %q is not a number: %v", formatVersion, err)
	}
	return v
}

// TestFileStoreGolden_Current writes the golden records through the engine
// and compares the resulting data directory with the fixture of the current
// formatVersion byte for byte, in each at-rest posture.
func TestFileStoreGolden_Current(t *testing.T) {
	for _, g := range goldenFileStores {
		t.Run(g.atRest, func(t *testing.T) {
			dir := t.TempDir()
			e, err := New(dir, g.opts...)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if g.nameKey != nil {
				k, err := newNameKey(algparams.HMACSHA256, g.nameKey)
				if err != nil {
					t.Fatalf("newNameKey: %v", err)
				}
				writeNameKey(t, dir, k.marshal())
			}
			for _, r := range goldenFileRecords {
				if err := e.Set([]byte(r.key), []byte(r.value)); err != nil {
					t.Fatalf("Set %q: %v", r.key, err)
				}
			}
			if err := e.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			got, err := formatgolden.PackDir(dir, func(name string) bool { return name == lockFileName })
			if err != nil {
				t.Fatalf("pack %s: %v", dir, err)
			}
			formatgolden.Current(t, g.format, fileStoreVersionConst, fileStoreVersion(t), "tar", got)
		})
	}
}

// TestFileStoreGolden_Fixtures opens every checked-in data-directory fixture
// with the current engine and reads the golden records back, and checks each
// file of the fixture against the layout it was written with.
func TestFileStoreGolden_Fixtures(t *testing.T) {
	for _, g := range goldenFileStores {
		t.Run(g.atRest, func(t *testing.T) {
			for _, f := range formatgolden.Fixtures(t, g.format) {
				checkGoldenFileStore(t, g, f)
			}
		})
	}
}

func checkGoldenFileStore(t *testing.T, g goldenFileStore, f formatgolden.Fixture) {
	t.Helper()
	field := func(name string, got, want any) {
		t.Helper()
		formatgolden.Field(t, g.format, fileStoreVersionConst, f, name, got, want)
	}
	failed := func(err error) {
		t.Helper()
		formatgolden.DecodeFailed(t, g.format, fileStoreVersionConst, f, err)
	}
	entries, err := formatgolden.UnpackEntries(f.Data)
	if err != nil {
		failed(err)
	}
	files := make(map[string][]byte, len(entries))
	for _, en := range entries {
		files[en.Name] = en.Data
	}
	field(formatMarkerFileName, string(files[formatMarkerFileName]), fmt.Sprintf("%d/%s", f.Version, g.atRest))

	recordName := func(key string) string { return hashHex([]byte(key)) }
	wantFiles := len(goldenFileRecords) + 1
	if g.nameKey != nil {
		wantFiles++
		header, storeKey, err := algparams.Parse(files[nameKeyFileName])
		if err != nil {
			failed(err)
		}
		field(nameKeyFileName+" MAC", header.MAC, algparams.HMACSHA256)
		field(nameKeyFileName+" key", storeKey, g.nameKey)
		stored := files[nameKeyFileName][:len(files[nameKeyFileName])-len(storeKey)]
		recordName = func(key string) string {
			mac := hmac.New(sha256.New, g.nameKey)
			mac.Write(stored)
			mac.Write([]byte(key))
			return hex.EncodeToString(mac.Sum(nil))
		}
	}
	field("file count", len(files), wantFiles)
	for _, r := range goldenFileRecords {
		name := recordName(r.key)
		p := path.Join(name[:shardHexLen], name[shardHexLen:2*shardHexLen], name)
		raw, ok := files[p]
		if !ok {
			failed(fmt.Errorf("no record file %s for key %q", p, r.key))
		}
		key, value, err := decodeRecord(p, raw)
		if err != nil {
			failed(err)
		}
		field(p+" key", strconv.Quote(string(key)), strconv.Quote(r.key))
		field(p+" value", strconv.Quote(string(value)), strconv.Quote(r.value))
	}

	dir := t.TempDir()
	if err := formatgolden.UnpackDir(f.Data, dir); err != nil {
		t.Fatalf("unpack %s: %v", f.Path, err)
	}
	e, err := New(dir, g.opts...)
	if err != nil {
		failed(err)
	}
	for _, r := range goldenFileRecords {
		got, err := e.Get([]byte(r.key))
		if err != nil {
			failed(err)
		}
		field("Get "+strconv.Quote(r.key), strconv.Quote(string(got)), strconv.Quote(r.value))
	}
	if err := e.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestFileJournalGolden_Current guards the bytes of a commit journal.
func TestFileJournalGolden_Current(t *testing.T) {
	formatgolden.Current(t, fileJournalFormat, fileJournalVersionConst, fileJournalVersion, "bin", encodeJournal(goldenJournalOps))
}

// TestFileJournalGolden_Fixtures replays every checked-in journal fixture with
// the current decoder.
func TestFileJournalGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, fileJournalFormat) {
		ops, err := decodeJournal(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, fileJournalFormat, fileJournalVersionConst, f, err)
		}
		formatgolden.Field(t, fileJournalFormat, fileJournalVersionConst, f, "magic", strconv.Quote(string(f.Data[:len(journalMagic)])),
			strconv.Quote(fmt.Sprintf("QRDBFJ%d\x00", f.Version)))
		checkGoldenJournalOps(t, fileJournalFormat, fileJournalVersionConst, f, ops)
	}
}

func checkGoldenJournalOps(t *testing.T, format, versionConst string, f formatgolden.Fixture, ops []storage.BufferedOp) {
	t.Helper()
	formatgolden.Field(t, format, versionConst, f, "op count", len(ops), len(goldenJournalOps))
	for i, want := range goldenJournalOps {
		op := ops[i]
		formatgolden.Field(t, format, versionConst, f, fmt.Sprintf("op %d key", i), strconv.Quote(string(op.Key)), strconv.Quote(string(want.Key)))
		formatgolden.Field(t, format, versionConst, f, fmt.Sprintf("op %d deleted", i), op.Deleted, want.Deleted)
		formatgolden.Field(t, format, versionConst, f, fmt.Sprintf("op %d value", i), strconv.Quote(string(op.Value)), strconv.Quote(string(want.Value)))
	}
}
