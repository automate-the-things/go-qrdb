// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

// database_objstore_test.go drives a database created with
// `--backend objstore` (storage-engines, row object-storage-provider) through
// the real CLI binary against a live qrdbd: create with a barrier and a data
// directory, KV and collection round trips, an OS-process restart, read back,
// drop. The node runs go-objstore's local provider, whose bucket defaults to
// <node data dir>/objstore; the database's objects live there under the
// prefix "db-<instance>", the instance recorded in
// <database data dir>/QRDB-OBJSTORE-INSTANCE.
package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestCLI_DatabaseObjstore_Lifecycle creates a backend objstore database,
// writes KV and a document, proves both land as objects under the
// database's own bucket prefix (never in plaintext), restarts the node, reads
// both back, and drops the database: the drop leaves no object under the
// prefix.
func TestCLI_DatabaseObjstore_Lifecycle(t *testing.T) {
	bin := buildBinary(t)
	cli := buildCLIBinary(t)

	node := startCLIEncNode(t, bin, "[db-objstore] ")

	dbName := fmt.Sprintf("objstore-db-%d", time.Now().UnixNano())
	dbDir := t.TempDir()
	const passphrase = "objstore-database-barrier-passphrase"
	dropped := false
	t.Cleanup(func() {
		if !dropped {
			_, _ = runQRDB(t, cli, node.connArgs, "database", "drop", dbName)
		}
	})

	out, err := runQRDB(t, cli, node.connArgs, "database", "create", dbName,
		"--data-dir", dbDir,
		"--backend", "objstore", "--barrier-enabled",
		"--barrier-strategy", "passphrase",
		"--barrier-passphrase", passphrase,
	)
	if err != nil {
		t.Fatalf("database create --backend objstore: %v\noutput: %s", err, out)
	}

	key, value := "greeting", "hello-objstore-database-plaintext-marker"
	if out, err = runQRDB(t, cli, node.connArgs, "--database", dbName, "kv", "put", key, value); err != nil {
		t.Fatalf("kv put --database %s: %v\noutput: %s", dbName, err, out)
	}
	if out, err = runQRDB(t, cli, node.connArgs, "--database", dbName, "kv", "get", key); err != nil || strings.TrimSpace(out) != value {
		t.Fatalf("kv get --database %s %s = %q (err=%v), want %q", dbName, key, strings.TrimSpace(out), err, value)
	}

	col, docName := "objstore-col", "objstore-document-plaintext-marker"
	if out, err = runQRDB(t, cli, node.connArgs, "--database", dbName, "collection", "create", col); err != nil {
		t.Fatalf("collection create --database %s: %v\noutput: %s", dbName, err, out)
	}
	out, err = runQRDB(t, cli, node.connArgs, "--database", dbName, "--output", "json",
		"collection", "doc", "insert", col, "--data", fmt.Sprintf(`{"name":%q}`, docName))
	if err != nil {
		t.Fatalf("collection doc insert --database %s: %v\noutput: %s", dbName, err, out)
	}
	var inserted transport.InsertDocumentResponse
	if jerr := json.Unmarshal([]byte(out), &inserted); jerr != nil || inserted.ID == 0 {
		t.Fatalf("decode `collection doc insert` = %+v (err=%v)\noutput: %s", inserted, jerr, out)
	}
	docID := strconv.FormatUint(inserted.ID, 10)
	assertObjstoreDocument(t, cli, node.connArgs, dbName, col, docID, docName)

	// The store keeps its objects in the node's bucket under its own prefix.
	prefixDir := objstoreDatabasePrefixDir(t, node.dataDir, dbDir)
	// A restart closes the store, which flushes its memtable to SSTable
	// objects in the bucket.
	node.restart(t, bin, "[db-objstore-r1] ")
	waitForBarrierStatusReachable(t, node.ca, node.adminPort, 90*time.Second)
	waitForHealthy(t, node.dataDir, 90*time.Second)
	waitForAdmin(t, node.ca.Pool, node.adminPort, 90*time.Second)

	if objects := objstoreObjectsUnder(t, prefixDir); len(objects) == 0 {
		t.Fatalf("no object under the database's bucket prefix %s after a restart", prefixDir)
	}
	assertPlaintextAbsentInDir(t, prefixDir, []byte(value))
	assertPlaintextAbsentInDir(t, prefixDir, []byte(docName))

	// The database barrier does not survive the restart unsealed.
	if status := cliDatabaseBarrierStatus(t, cli, node.connArgs, dbName); status.Sealed {
		if out, err = runQRDB(t, cli, node.connArgs, "database", "unseal", dbName, "--secret", passphrase); err != nil {
			t.Fatalf("database unseal after restart: %v\noutput: %s", err, out)
		}
	}
	if out, err = runQRDB(t, cli, node.connArgs, "--database", dbName, "kv", "get", key); err != nil || strings.TrimSpace(out) != value {
		t.Fatalf("kv get --database %s %s after restart = %q (err=%v), want %q", dbName, key, strings.TrimSpace(out), err, value)
	}
	assertObjstoreDocument(t, cli, node.connArgs, dbName, col, docID, docName)

	if out, err = runQRDB(t, cli, node.connArgs, "database", "drop", dbName); err != nil {
		t.Fatalf("database drop %s: %v\noutput: %s", dbName, err, out)
	}
	dropped = true
	if objects := objstoreObjectsUnder(t, prefixDir); len(objects) != 0 {
		t.Fatalf("objects under the dropped database's prefix: %v", objects)
	}
	if _, err := os.Stat(filepath.Join(dbDir, "QRDB-OBJSTORE-INSTANCE")); !os.IsNotExist(err) {
		t.Fatalf("instance marker after drop: stat err = %v, want it absent", err)
	}
}

// assertObjstoreDocument reads document id of collection col in database db
// and checks its name field.
func assertObjstoreDocument(t *testing.T, cli string, connArgs []string, db, col, id, name string) {
	t.Helper()
	out, err := runQRDB(t, cli, connArgs, "--database", db, "--output", "json", "collection", "doc", "get", col, id)
	if err != nil {
		t.Fatalf("collection doc get --database %s %s %s: %v\noutput: %s", db, col, id, err, out)
	}
	var got transport.DocumentResponse
	if jerr := json.Unmarshal([]byte(out), &got); jerr != nil {
		t.Fatalf("decode `collection doc get` JSON: %v\noutput: %s", jerr, out)
	}
	if got.Document["name"] != name {
		t.Fatalf("collection doc get --database %s %s %s: Document = %+v, want name=%s", db, col, id, got.Document, name)
	}
}

// objstoreDatabasePrefixDir returns the local provider's directory holding
// the objects of the database store whose data directory is dbDir.
func objstoreDatabasePrefixDir(t *testing.T, nodeDataDir, dbDir string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dbDir, "QRDB-OBJSTORE-INSTANCE"))
	if err != nil {
		t.Fatalf("read the database's objstore instance marker: %v", err)
	}
	instance := string(bytes.TrimSpace(raw))
	if instance == "" {
		t.Fatal("empty objstore instance marker")
	}
	return filepath.Join(nodeDataDir, "objstore", "db-"+instance)
}

// objstoreObjectsUnder lists the regular files under dir; a missing dir has
// none.
func objstoreObjectsUnder(t *testing.T, dir string) []string {
	t.Helper()
	var names []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.Type().IsRegular() {
			names = append(names, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return names
}
