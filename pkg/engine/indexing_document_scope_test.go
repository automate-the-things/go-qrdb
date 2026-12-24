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

package engine

import (
	"testing"

	gocodeccbor "github.com/jeremyhahn/go-codec/pkg/cbor"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// The tests in this file are replay regressions. A committed put of a value
// that is not a JSON object, under a key a collection ("__col:") index
// covers, applies as it always has: the value is stored and not indexed.
// Apply semantics of an existing Raft command never change, so an old log
// replays and a mixed-version cluster converges; collections refuse such a
// write before it is proposed (pkg/service).

// cborDocument is a collection document in a non-JSON storage codec: valid
// CBOR, unreadable to the JSON index extractor.
func cborDocument(t *testing.T) string {
	t.Helper()
	b, err := gocodeccbor.New[map[string]string]().Marshal(map[string]string{"email": "a@example.com"})
	if err != nil {
		t.Fatalf("cbor Marshal: %v", err)
	}
	return string(b)
}

func uniqueIndexCmd(name, keyPrefix string) []byte {
	return mustEncode(protocol.EncodeIndexCreateOpts(name, "email", protocol.IndexCreateOptions{
		Unique:    true,
		KeyPrefix: keyPrefix,
	}))
}

func assertDocWriteAdmitted(t *testing.T, res sm.Result) {
	t.Helper()
	if msg, ok := protocol.DecodeAppError(res.Data); ok {
		t.Fatalf("write was refused: %s", msg)
	}
}

func TestCheckUniqueViolation_ReplayIndexedNonJSONDocumentAdmitted(t *testing.T) {
	const name = "t/db/db.users.email"
	indexes := map[string]index.Index{name: nil}
	scopes := map[string][]byte{name: ComposeIndexScope(name, "__col:db:users/")}
	key := []byte("t/db/__col:db:users/1")

	if err := CheckUniqueViolation(nil, indexes, map[string]string{name: "email"}, scopes, key, []byte(cborDocument(t))); err != nil {
		t.Fatalf("CheckUniqueViolation = %v, want nil (not a JSON object, nothing to index)", err)
	}
	if err := checkUniqueViolationsBatchUnordered(nil, indexes, map[string]string{name: "email"}, scopes,
		[]indexedPut{{Key: key, Value: []byte(cborDocument(t))}}, nil); err != nil {
		t.Fatalf("checkUniqueViolationsBatchUnordered = %v, want nil", err)
	}
	if err := CheckUniqueViolationsBatch(nil, indexes, map[string]string{name: "email"}, scopes,
		[]indexedWrite{{Key: key, Value: []byte(cborDocument(t))}}, nil); err != nil {
		t.Fatalf("CheckUniqueViolationsBatch = %v, want nil", err)
	}
}

func TestMVCCEngine_ReplayIndexedNonJSONDocumentApplies(t *testing.T) {
	eng := newScopedEngine(t)
	const idxName = "db.users.email"
	applyOne(t, eng, 1, uniqueIndexCmd(idxName, "__col:db:users/"))

	assertDocWriteAdmitted(t, applyMVCCPut(t, eng, 2, "__col:db:users/1", cborDocument(t)))

	kv, err := eng.store.Get([]byte("__col:db:users/1"))
	if err != nil || kv == nil {
		t.Fatalf("committed document not stored: kv=%v err=%v", kv, err)
	}
	if keys := indexedKeys(t, eng, idxName); len(keys) != 0 {
		t.Fatalf("index entries for a non-JSON document: %v", keys)
	}
}

func TestMVCCEngine_DocumentScopeOtherScopesAdmitUndecodable(t *testing.T) {
	cases := []struct {
		label, idxName, prefix, key string
	}{
		{"unscoped", "users.email", "", "__col:db:users/1"},
		{"non-collection prefix", "app.users.email", "app/users/", "app/users/1"},
	}
	for i, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			eng := newScopedEngine(t)
			applyOne(t, eng, 1, uniqueIndexCmd(c.idxName, c.prefix))
			assertDocWriteAdmitted(t, applyMVCCPut(t, eng, 2, c.key, cborDocument(t)))
			kv, err := eng.store.Get([]byte(c.key))
			if err != nil {
				t.Fatalf("case %d Get: %v", i, err)
			}
			if kv == nil {
				t.Fatalf("case %d: admitted write did not land", i)
			}
		})
	}
}

func TestKVEngine_ReplayIndexedNonJSONDocumentApplies(t *testing.T) {
	eng := newScopedKVEngine(t)
	const idxName = "t/db/db.users.email"
	applyKVEntries(t, eng, []sm.Entry{{Index: 1, Cmd: uniqueIndexCmd(idxName, "__col:db:users/")}})

	key := "t/db/__col:db:users/1"
	res := applyKVEntries(t, eng, []sm.Entry{kvPutEntry(2, key, cborDocument(t))})
	assertDocWriteAdmitted(t, res[0])

	val, err := eng.stg.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if val == nil {
		t.Fatal("committed document not stored")
	}
	if keys := kvIndexedKeys(t, eng, idxName); len(keys) != 0 {
		t.Fatalf("index entries for a non-JSON document: %v", keys)
	}
}

func TestKVEngine_DocumentScopeOtherScopesAdmitUndecodable(t *testing.T) {
	cases := []struct {
		label, idxName, prefix, key string
	}{
		{"unscoped", "users.email", "", "__col:db:users/1"},
		{"non-collection prefix", "app.users.email", "app/users/", "app/users/1"},
	}
	for _, c := range cases {
		t.Run(c.label, func(t *testing.T) {
			eng := newScopedKVEngine(t)
			applyKVEntries(t, eng, []sm.Entry{{Index: 1, Cmd: uniqueIndexCmd(c.idxName, c.prefix)}})
			res := applyKVEntries(t, eng, []sm.Entry{kvPutEntry(2, c.key, cborDocument(t))})
			assertDocWriteAdmitted(t, res[0])
			val, err := eng.stg.Get([]byte(c.key))
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if val == nil {
				t.Fatal("admitted write did not land")
			}
		})
	}
}
