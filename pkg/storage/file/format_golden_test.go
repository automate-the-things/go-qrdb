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

package file

import (
	"fmt"
	"path"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The file engine's golden fixtures:
//
//   - file-store.v<formatVersion>.tar is a plaintext data directory as the
//     engine writes it (the format marker and one record file per key, under
//     its two-level shard path), packed by formatgolden.PackDir without the
//     lock file.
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
// formatVersion byte for byte.
func TestFileStoreGolden_Current(t *testing.T) {
	dir := t.TempDir()
	e, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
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
	formatgolden.Current(t, fileStoreFormat, fileStoreVersionConst, fileStoreVersion(t), "tar", got)
}

// TestFileStoreGolden_Fixtures opens every checked-in data-directory fixture
// with the current engine and reads the golden records back, and checks each
// file of the fixture against the layout it was written with.
func TestFileStoreGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, fileStoreFormat) {
		entries, err := formatgolden.UnpackEntries(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, fileStoreFormat, fileStoreVersionConst, f, err)
		}
		files := make(map[string][]byte, len(entries))
		for _, en := range entries {
			files[en.Name] = en.Data
		}
		formatgolden.Field(t, fileStoreFormat, fileStoreVersionConst, f, "file count", len(files), len(goldenFileRecords)+1)
		formatgolden.Field(t, fileStoreFormat, fileStoreVersionConst, f, formatMarkerFileName, string(files[formatMarkerFileName]),
			fmt.Sprintf("%d/%s", f.Version, atRestPlaintext))
		for _, r := range goldenFileRecords {
			name := hashHex([]byte(r.key))
			p := path.Join(name[:shardHexLen], name[shardHexLen:2*shardHexLen], name)
			raw, ok := files[p]
			if !ok {
				formatgolden.DecodeFailed(t, fileStoreFormat, fileStoreVersionConst, f, fmt.Errorf("no record file %s for key %q", p, r.key))
			}
			key, value, err := decodeRecord(p, raw)
			if err != nil {
				formatgolden.DecodeFailed(t, fileStoreFormat, fileStoreVersionConst, f, err)
			}
			formatgolden.Field(t, fileStoreFormat, fileStoreVersionConst, f, p+" key", strconv.Quote(string(key)), strconv.Quote(r.key))
			formatgolden.Field(t, fileStoreFormat, fileStoreVersionConst, f, p+" value", strconv.Quote(string(value)), strconv.Quote(r.value))
		}

		dir := t.TempDir()
		if err := formatgolden.UnpackDir(f.Data, dir); err != nil {
			t.Fatalf("unpack %s: %v", f.Path, err)
		}
		e, err := New(dir)
		if err != nil {
			formatgolden.DecodeFailed(t, fileStoreFormat, fileStoreVersionConst, f, err)
		}
		for _, r := range goldenFileRecords {
			got, err := e.Get([]byte(r.key))
			if err != nil {
				formatgolden.DecodeFailed(t, fileStoreFormat, fileStoreVersionConst, f, err)
			}
			formatgolden.Field(t, fileStoreFormat, fileStoreVersionConst, f, "Get "+strconv.Quote(r.key), strconv.Quote(string(got)), strconv.Quote(r.value))
		}
		if err := e.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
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
