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

package objstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objmemory "github.com/jeremyhahn/go-objstore/pkg/memory"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The object-storage engine's golden fixtures. A store's unit is a set of
// objects, so the store fixtures are formatgolden.PackEntries archives of
// every object (name and bytes):
//
//   - objstore-layout.v<formatVersion>.tar: the flat encoded-name layout, the
//     format marker plus one directly named and one hashed key.
//   - objstore-lsm.v<lsmFormatVersion>.tar: the object-storage-lsm marker
//     EnsureLSMFormat writes into an empty store.
//   - objstore-journal.v1.bin: a commit journal image (QRDBOJ1).
const (
	objLayoutFormat          = "objstore-layout"
	objLayoutVersionConst    = "objstore.formatVersion"
	objLSMFormat             = "objstore-lsm"
	objLSMVersionConst       = "objstore.lsmFormatVersion"
	objJournalFormat         = "objstore-journal"
	objJournalVersionConst   = "objstore.journalMagic (QRDBOJ1)"
	objJournalFixtureVersion = 1
)

// goldenObjRecords are the keys the layout fixture holds: a short key stored
// under its hex name, a key whose hex name spans two segments, and a key too
// long for a direct name, stored under its hash with the key in the record.
func goldenObjRecords() []struct{ key, value []byte } {
	return []struct{ key, value []byte }{
		{[]byte("orders/42"), []byte("{\"total\":1999}")},
		{bytes.Repeat([]byte{0xab}, 70), []byte{}},
		{bytes.Repeat([]byte("h"), objcommon.MaxKeyLength), []byte("hashed value")},
	}
}

var goldenObjJournalOps = []storage.BufferedOp{
	{Key: []byte("orders/42"), Value: []byte("{\"total\":1999}")},
	{Key: []byte("orders/43"), Deleted: true},
	{Key: []byte("empty"), Value: []byte{}},
}

func parseObjVersion(t *testing.T, name, v string) uint64 {
	t.Helper()
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		t.Fatalf("%s %q is not a number: %v", name, v, err)
	}
	return n
}

// packObjects returns every object of store as a fixture archive.
func packObjects(t *testing.T, store objcommon.Storage) []byte {
	t.Helper()
	ctx := context.Background()
	names, err := store.ListWithContext(ctx, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	entries := make([]formatgolden.Entry, 0, len(names))
	for _, name := range names {
		rc, err := store.GetWithContext(ctx, name)
		if err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		entries = append(entries, formatgolden.Entry{Name: name, Data: data})
	}
	out, err := formatgolden.PackEntries(entries)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	return out
}

// storeFromFixture returns a memory store holding a fixture's objects.
func storeFromFixture(t *testing.T, format, versionConst string, f formatgolden.Fixture) (objcommon.Storage, map[string][]byte) {
	t.Helper()
	entries, err := formatgolden.UnpackEntries(f.Data)
	if err != nil {
		formatgolden.DecodeFailed(t, format, versionConst, f, err)
	}
	store := objmemory.New()
	objects := make(map[string][]byte, len(entries))
	for _, en := range entries {
		if err := store.Put(en.Name, bytes.NewReader(en.Data)); err != nil {
			t.Fatalf("put %s: %v", en.Name, err)
		}
		objects[en.Name] = en.Data
	}
	return store, objects
}

// TestObjstoreLayoutGolden_Current writes the golden records through the
// engine into an empty store and compares its objects with the fixture of
// the current formatVersion byte for byte.
func TestObjstoreLayoutGolden_Current(t *testing.T) {
	store := objmemory.New()
	e := &Engine{store: store, journal: store, provider: "memory"}
	if err := e.ensureFormatMarkerFor(""); err != nil {
		t.Fatalf("ensureFormatMarker: %v", err)
	}
	for _, r := range goldenObjRecords() {
		if err := e.Set(r.key, r.value); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	formatgolden.Current(t, objLayoutFormat, objLayoutVersionConst, parseObjVersion(t, "formatVersion", formatVersion), "tar", packObjects(t, store))
}

// TestObjstoreLayoutGolden_Fixtures opens every checked-in layout fixture with
// the current engine, decodes each object's name and record, and reads the
// golden records back.
func TestObjstoreLayoutGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, objLayoutFormat) {
		store, objects := storeFromFixture(t, objLayoutFormat, objLayoutVersionConst, f)
		records := goldenObjRecords()
		formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, "object count", len(objects), len(records)+1)
		formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, formatMarkerName, string(objects[formatMarkerName]), strconv.FormatUint(f.Version, 10))

		decoded := map[string][]byte{}
		hashed := 0
		for name, data := range objects {
			if name == formatMarkerName {
				continue
			}
			if key, ok := decodeDirectName(name); ok {
				decoded[string(key)] = data
				continue
			}
			if !isHashedName(name) {
				formatgolden.DecodeFailed(t, objLayoutFormat, objLayoutVersionConst, f, fmt.Errorf("object %q is neither a direct nor a hashed name", name))
			}
			key, value, err := readHashedRecord(name, bytes.NewReader(data), true)
			if err != nil {
				formatgolden.DecodeFailed(t, objLayoutFormat, objLayoutVersionConst, f, err)
			}
			hashed++
			decoded[string(key)] = value
		}
		formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, "hashed objects", hashed, 1)

		e := &Engine{store: store, journal: store, provider: "memory"}
		if err := e.ensureFormatMarkerFor(""); err != nil {
			formatgolden.DecodeFailed(t, objLayoutFormat, objLayoutVersionConst, f, err)
		}
		for i, r := range records {
			value, ok := decoded[string(r.key)]
			formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, fmt.Sprintf("record %d present", i), ok, true)
			formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, fmt.Sprintf("record %d value", i), strconv.Quote(string(value)), strconv.Quote(string(r.value)))
			got, err := e.Get(r.key)
			if err != nil {
				formatgolden.DecodeFailed(t, objLayoutFormat, objLayoutVersionConst, f, err)
			}
			formatgolden.Field(t, objLayoutFormat, objLayoutVersionConst, f, fmt.Sprintf("Get record %d", i), strconv.Quote(string(got)), strconv.Quote(string(r.value)))
		}
	}
}

// TestObjstoreLSMGolden_Current guards the objects EnsureLSMFormat writes into
// an empty store.
func TestObjstoreLSMGolden_Current(t *testing.T) {
	store := objmemory.New()
	if err := EnsureLSMFormat(context.Background(), store); err != nil {
		t.Fatalf("EnsureLSMFormat: %v", err)
	}
	formatgolden.Current(t, objLSMFormat, objLSMVersionConst, parseObjVersion(t, "lsmFormatVersion", lsmFormatVersion), "tar", packObjects(t, store))
}

// TestObjstoreLSMGolden_Fixtures checks that the current code accepts the
// marker of every checked-in LSM fixture.
func TestObjstoreLSMGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, objLSMFormat) {
		store, objects := storeFromFixture(t, objLSMFormat, objLSMVersionConst, f)
		formatgolden.Field(t, objLSMFormat, objLSMVersionConst, f, "object count", len(objects), 1)
		formatgolden.Field(t, objLSMFormat, objLSMVersionConst, f, formatMarkerName, string(objects[formatMarkerName]), strconv.FormatUint(f.Version, 10))
		if err := EnsureLSMFormat(context.Background(), store); err != nil {
			formatgolden.DecodeFailed(t, objLSMFormat, objLSMVersionConst, f, err)
		}
	}
}

// TestObjstoreJournalGolden_Current guards the bytes of a commit journal.
func TestObjstoreJournalGolden_Current(t *testing.T) {
	formatgolden.Current(t, objJournalFormat, objJournalVersionConst, objJournalFixtureVersion, "bin", encodeJournal(goldenObjJournalOps))
}

// TestObjstoreJournalGolden_Fixtures replays every checked-in journal fixture
// with the current decoder.
func TestObjstoreJournalGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, objJournalFormat) {
		ops, err := decodeJournal(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, objJournalFormat, objJournalVersionConst, f, err)
		}
		formatgolden.Field(t, objJournalFormat, objJournalVersionConst, f, "magic", strconv.Quote(string(f.Data[:len(journalMagic)])),
			strconv.Quote(fmt.Sprintf("QRDBOJ%d\x00", f.Version)))
		formatgolden.Field(t, objJournalFormat, objJournalVersionConst, f, "op count", len(ops), len(goldenObjJournalOps))
		for i, want := range goldenObjJournalOps {
			op := ops[i]
			formatgolden.Field(t, objJournalFormat, objJournalVersionConst, f, fmt.Sprintf("op %d key", i), strconv.Quote(string(op.Key)), strconv.Quote(string(want.Key)))
			formatgolden.Field(t, objJournalFormat, objJournalVersionConst, f, fmt.Sprintf("op %d deleted", i), op.Deleted, want.Deleted)
			formatgolden.Field(t, objJournalFormat, objJournalVersionConst, f, fmt.Sprintf("op %d value", i), strconv.Quote(string(op.Value)), strconv.Quote(string(want.Value)))
		}
	}
}
