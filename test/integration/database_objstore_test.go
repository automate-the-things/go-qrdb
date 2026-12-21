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
// <store dir>/QRDB-OBJSTORE-INSTANCE. A --data-dir that exists is adopted:
// the store dir is qrdb-<database>-<hex> inside it, which the drop removes
// while the adopted directory stays. On a Raft-mode cluster the
// database is held by the node that created it and reached through the
// others. A barrier-isolated tenant creates one like the system tenant; a
// volume-isolated tenant, whose databases are served from its own volume
// store, is refused one.
package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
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
	gapsBefore := cliUnencryptedAtRest(t, cli, node.connArgs)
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

	// With the seal on, the database's store is sealed by the barrier, so the
	// capability report names no new gap for it.
	assertNoNewUnencryptedGap(t, cli, node.connArgs, gapsBefore, dbName)

	// The store keeps its objects in the node's bucket under its own prefix.
	// --data-dir names a directory that exists, so it is adopted: the store
	// lives in a directory of its own the create made inside it.
	storeDir := adoptedStoreDir(t, dbDir, dbName)
	prefixDir := objstoreDatabasePrefixDir(t, node.dataDir, storeDir)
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
	assertAdoptedStoreDropped(t, dbDir, storeDir)
}

// TestCLI_DatabaseObjstore_PerTransport drives an objstore database's
// create, KV and collection round trip and drop over each transport the
// database tests drive. The restart and the bucket check after it are in
// TestCLI_DatabaseObjstore_Lifecycle; here each drop must leave no object
// under the database's prefix of the node's bucket.
func TestCLI_DatabaseObjstore_PerTransport(t *testing.T) {
	t.Parallel()
	node := startMultiProtocolNode(t)

	for _, proto := range multiProtocols {
		proto := proto
		t.Run(proto.name, func(t *testing.T) {
			conn := node.cliArgsFor(proto)
			dbName := fmt.Sprintf("objstore-%s-%d", proto.name, time.Now().UnixNano())
			dbDir := t.TempDir()
			dropped := false
			t.Cleanup(func() {
				if !dropped {
					_, _ = runQRDB(t, node.cli, conn, "database", "drop", dbName)
				}
			})

			out, err := runQRDB(t, node.cli, conn, "database", "create", dbName,
				"--data-dir", dbDir,
				"--backend", "objstore", "--barrier-enabled",
				"--barrier-strategy", "passphrase",
				"--barrier-passphrase", "objstore-"+proto.name+"-barrier-passphrase",
			)
			if err != nil {
				t.Fatalf("[%s] database create --backend objstore: %v\noutput: %s", proto.name, err, out)
			}
			storeDir := adoptedStoreDir(t, dbDir, dbName)
			prefixDir := objstoreDatabasePrefixDir(t, node.dataDir, storeDir)

			key, value := "k-"+proto.name, "v-"+proto.name
			if out, err = runQRDB(t, node.cli, conn, "--database", dbName, "kv", "put", key, value); err != nil {
				t.Fatalf("[%s] kv put: %v\noutput: %s", proto.name, err, out)
			}
			if out, err = runQRDB(t, node.cli, conn, "--database", dbName, "kv", "get", key); err != nil || strings.TrimSpace(out) != value {
				t.Fatalf("[%s] kv get %s = %q (err=%v), want %q", proto.name, key, strings.TrimSpace(out), err, value)
			}

			col, docName := "col-"+proto.name, "doc-"+proto.name
			if out, err = runQRDB(t, node.cli, conn, "--database", dbName, "collection", "create", col); err != nil {
				t.Fatalf("[%s] collection create: %v\noutput: %s", proto.name, err, out)
			}
			out, err = runQRDB(t, node.cli, conn, "--database", dbName, "--output", "json",
				"collection", "doc", "insert", col, "--data", fmt.Sprintf(`{"name":%q}`, docName))
			if err != nil {
				t.Fatalf("[%s] collection doc insert: %v\noutput: %s", proto.name, err, out)
			}
			var inserted transport.InsertDocumentResponse
			if jerr := json.Unmarshal([]byte(out), &inserted); jerr != nil || inserted.ID == 0 {
				t.Fatalf("[%s] decode `collection doc insert` = %+v (err=%v)\noutput: %s", proto.name, inserted, jerr, out)
			}
			assertObjstoreDocument(t, node.cli, conn, dbName, col, strconv.FormatUint(inserted.ID, 10), docName)
			// No object is written under the prefix before a memtable flush
			// (TestCLI_DatabaseObjstore_Lifecycle proves objects land there after
			// a restart), but the store created the prefix: a wrong directory fails.
			if info, serr := os.Stat(prefixDir); serr != nil || !info.IsDir() {
				t.Fatalf("[%s] database's bucket prefix %s before the drop: stat err = %v, want a directory", proto.name, prefixDir, serr)
			}

			if out, err = runQRDB(t, node.cli, conn, "database", "drop", dbName); err != nil {
				t.Fatalf("[%s] database drop: %v\noutput: %s", proto.name, err, out)
			}
			dropped = true
			if objects := objstoreObjectsUnder(t, prefixDir); len(objects) != 0 {
				t.Fatalf("[%s] objects under the dropped database's prefix: %v", proto.name, objects)
			}
			assertAdoptedStoreDropped(t, dbDir, storeDir)
		})
	}
}

// TestCLI_DatabaseObjstore_IsolatedTenant drives an objstore database of a
// tenant other than the system tenant on a Raft-mode node (plan #1862 Q4,
// rulings 1897 and 1954): a barrier-isolated tenant creates one, writes and
// reads it, and drops it, its objects under a prefix of the node's bucket;
// a volume-isolated tenant, whose every database is served from the tenant's
// own volume store, is refused one.
func TestCLI_DatabaseObjstore_IsolatedTenant(t *testing.T) {
	t.Parallel()
	node := startTenantEntitlementNode(t)
	testObjstoreIsolatedTenant(t, node, multiProtocols[0])
}

// TestCLI_DatabaseObjstore_IsolatedTenant_Standalone is
// TestCLI_DatabaseObjstore_IsolatedTenant on a standalone node.
func TestCLI_DatabaseObjstore_IsolatedTenant_Standalone(t *testing.T) {
	t.Parallel()
	node := startStandaloneModeNodeWithConfig(t, "pebble", objstoreIsolatedTenantYAML(t.TempDir()))
	// Tenants register through the pooled path, and the catalog holds no
	// pool until one is created (startTenantEntitlementNode).
	createVolumePoolCLI(t, node.cli, node.cliArgsFor(multiProtocols[0]), "default")
	testObjstoreIsolatedTenant(t, node, multiProtocols[0])
}

// objstoreIsolatedTenantYAML entitles tenants on a standalone node to barrier
// and volume isolation over the volume pool at volumePoolDir.
func objstoreIsolatedTenantYAML(volumePoolDir string) string {
	return fmt.Sprintf(`storage:
  volume_pools:
    - name: default
      path: %s
tenant:
  default_entitlements:
    allowed_isolation_modes:
      - prefix
      - barrier
      - volume
    allow_volume_storage: true
    allow_system_managed_barrier: true
    allowed_volume_pools:
      - default
  default_quotas:
    max_databases: -1
    max_raft_groups: -1
    max_replicas_per_group: -1
    max_total_replicas: -1
    max_dedicated_wal_groups: -1
`, volumePoolDir)
}

// objstoreTenantConn creates a tenant of the given isolation on node and
// returns CLI flags authenticating as a user of it who may create, list,
// drop and use its databases.
func objstoreTenantConn(t *testing.T, node *multiProtoNode, proto multiProtocol, isolation string) (tenantID string, conn []string) {
	t.Helper()
	tenantID = fmt.Sprintf("os-%s-%d", isolation, time.Now().UnixNano())
	createTenantWithAdminCert(t, node, proto, tenantID, "Objstore "+isolation+" tenant", isolation, true, tenantID+"-admin")
	certPath, keyPath := node.ca.generateClientCertForTenant(t, tenantID)
	provisionTenantIdentityFor(t, node, tenantID, "objstore-db", []string{
		"databases:create", "databases:create_volume", "databases:read", "databases:list", "databases:delete",
		"kv:put", "kv:get",
	}, certPath)
	return tenantID, tenantCLIArgsForProto(node, proto, certPath, keyPath)
}

// testObjstoreIsolatedTenant is the body of the isolated-tenant tests.
func testObjstoreIsolatedTenant(t *testing.T, node *multiProtoNode, proto multiProtocol) {
	t.Helper()

	t.Run("a barrier-isolated tenant creates, writes, reads and drops one", func(t *testing.T) {
		tenantID, conn := objstoreTenantConn(t, node, proto, "barrier")
		dbName := fmt.Sprintf("objstore-%s", tenantID)
		dropped := false
		t.Cleanup(func() {
			if !dropped {
				_, _ = runQRDB(t, node.cli, conn, "database", "drop", dbName)
			}
		})
		// A tenant's --data-dir is discarded (the node places the database), so
		// it has no store of its own for a per-database barrier; the node seal
		// barrier still covers its objects.
		out, err := runQRDB(t, node.cli, conn, "database", "create", dbName, "--backend", "objstore")
		if err != nil {
			t.Fatalf("database create --backend objstore as barrier tenant %s: %v\noutput: %s", tenantID, err, out)
		}
		dbDir := objstoreInstanceDirOf(t, node.dataDir, dbName)
		prefixDir := objstoreDatabasePrefixDir(t, node.dataDir, dbDir)

		key, value := "k-isolated", "v-isolated-objstore"
		if out, err = runQRDB(t, node.cli, conn, "--database", dbName, "kv", "put", key, value); err != nil {
			t.Fatalf("kv put --database %s: %v\noutput: %s", dbName, err, out)
		}
		if out, err = runQRDB(t, node.cli, conn, "--database", dbName, "kv", "get", key); err != nil || strings.TrimSpace(out) != value {
			t.Fatalf("kv get --database %s %s = %q (err=%v), want %q", dbName, key, strings.TrimSpace(out), err, value)
		}
		// The store created its prefix in the node's bucket; no object
		// lands there before a memtable flush (TestCLI_DatabaseObjstore_Lifecycle).
		if info, serr := os.Stat(prefixDir); serr != nil || !info.IsDir() {
			t.Fatalf("database's bucket prefix %s: stat err = %v, want a directory", prefixDir, serr)
		}

		if out, err = runQRDB(t, node.cli, conn, "database", "drop", dbName); err != nil {
			t.Fatalf("database drop %s: %v\noutput: %s", dbName, err, out)
		}
		dropped = true
		if objects := objstoreObjectsUnder(t, prefixDir); len(objects) != 0 {
			t.Fatalf("objects under the dropped database's prefix: %v", objects)
		}
		if _, err := os.Stat(filepath.Join(dbDir, "QRDB-OBJSTORE-INSTANCE")); !os.IsNotExist(err) {
			t.Fatalf("instance marker after drop: stat err = %v, want it absent", err)
		}
	})

	t.Run("a volume-isolated tenant's create is refused", func(t *testing.T) {
		tenantID, conn := objstoreTenantConn(t, node, proto, "volume")
		dbName := fmt.Sprintf("objstore-%s", tenantID)
		out, err := runQRDB(t, node.cli, conn, "database", "create", dbName, "--backend", "objstore")
		if err == nil {
			t.Fatalf("database create --backend objstore as volume tenant %s succeeded; want it refused\noutput: %s", tenantID, out)
		}
		if !strings.Contains(out, `"volume"-isolated tenant`) {
			t.Fatalf("database create --backend objstore as volume tenant %s: %v\noutput: %s\nwant the backend isolation conflict", tenantID, err, out)
		}
		listing, err := runQRDB(t, node.cli, conn, "database", "list")
		if err != nil {
			t.Fatalf("database list: %v\noutput: %s", err, listing)
		}
		if strings.Contains(listing, dbName) {
			t.Fatalf("the refused database is listed: %s", listing)
		}
	})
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

// adoptedStoreDir returns the store directory a create made inside adopted,
// the existing directory it was given as --data-dir: the one entry named
// qrdb-<dbName>-<hex>, which the catalog records and a drop removes.
func adoptedStoreDir(t *testing.T, adopted, dbName string) string {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(adopted, "qrdb-"+dbName+"-*"))
	if err != nil {
		t.Fatalf("list the store directory of %s in %s: %v", dbName, adopted, err)
	}
	if len(matches) != 1 {
		t.Fatalf("store directories of %s in the adopted %s = %v, want exactly one", dbName, adopted, matches)
	}
	if info, serr := os.Lstat(matches[0]); serr != nil || !info.IsDir() {
		t.Fatalf("store directory %s: stat err = %v, want a directory", matches[0], serr)
	}
	return matches[0]
}

// assertAdoptedStoreDropped asserts a drop removed the store directory the
// create made, marker and all, and kept the adopted directory it was in.
func assertAdoptedStoreDropped(t *testing.T, adopted, storeDir string) {
	t.Helper()
	if _, err := os.Lstat(storeDir); !os.IsNotExist(err) {
		t.Fatalf("store directory %s after drop: stat err = %v, want it absent", storeDir, err)
	}
	if info, err := os.Lstat(adopted); err != nil || !info.IsDir() {
		t.Fatalf("adopted data directory %s after drop: stat err = %v, want it kept", adopted, err)
	}
}

// objstoreInstanceDirOf returns the data directory the node placed database
// dbName in -- the directory under nodeDataDir holding its objstore instance
// marker, with dbName in its path -- for a create that could not name one.
func objstoreInstanceDirOf(t *testing.T, nodeDataDir, dbName string) string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(nodeDataDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// An unreadable subtree is skipped; the count below decides.
			return nil
		}
		if !d.IsDir() && d.Name() == "QRDB-OBJSTORE-INSTANCE" && strings.Contains(path, dbName) {
			found = append(found, filepath.Dir(path))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s for %s's objstore instance marker: %v", nodeDataDir, dbName, err)
	}
	if len(found) != 1 {
		t.Fatalf("objstore instance markers for %s under %s: %v, want exactly one", dbName, nodeDataDir, found)
	}
	return found[0]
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

// cliUnencryptedAtRest returns the node's capability report's
// unencryptedAtRest entries.
func cliUnencryptedAtRest(t *testing.T, cli string, connArgs []string) []string {
	t.Helper()
	out, err := runQRDB(t, cli, connArgs, "--output", "json", "admin", "capabilities")
	if err != nil {
		t.Fatalf("admin capabilities: %v\noutput: %s", err, out)
	}
	var caps transport.CapabilitiesResponse
	if jerr := json.Unmarshal([]byte(out), &caps); jerr != nil {
		t.Fatalf("decode `admin capabilities` JSON: %v\noutput: %s", jerr, out)
	}
	return caps.UnencryptedAtRest
}

// assertNoNewUnencryptedGap fails when the capability report lists an
// unencryptedAtRest entry it did not list before (before), or one naming
// database db.
func assertNoNewUnencryptedGap(t *testing.T, cli string, connArgs, before []string, db string) {
	t.Helper()
	after := cliUnencryptedAtRest(t, cli, connArgs)
	if !slices.Equal(after, before) {
		t.Fatalf("unencryptedAtRest = %q after the objstore database was created, was %q; want no new entry", after, before)
	}
	for _, gap := range after {
		if strings.Contains(gap, db) {
			t.Fatalf("unencryptedAtRest entry %q names the objstore database %s", gap, db)
		}
	}
}

// TestDatabaseObjstore_RaftMode: three Raft-mode nodes. An objstore
// database of the system tenant is created with a barrier
// and a data directory on node A, which holds it: a write and a read through
// B, over every transport, are forwarded to A and served from A's objstore
// store. With A stopped, B answers with the owner error naming A, never with
// data of its own.
func TestDatabaseObjstore_RaftMode(t *testing.T) {
	c := startFwdCluster(t, 3)
	cli := buildCLIBinary(t)

	const db = "objstore-owner-held"
	owner, via := 0, 1
	if c.creator == owner {
		owner, via = 1, 2
	}
	ownerAddr := c.nodes[owner].raftAddr
	cliOn := func(node int, args ...string) string {
		t.Helper()
		full := append([]string{
			"--server", fmt.Sprintf("https://127.0.0.1:%d", c.nodes[node].admin),
			"--ca-file", c.ca.CertPath,
			"--cert-file", c.sysCert,
			"--key-file", c.sysKey,
			"--timeout", "20s",
		}, args...)
		out, err := runCLI(t, cli, full...)
		if err != nil {
			t.Fatalf("qrdb %v on node %d: %v\noutput: %s", args, node+1, err, out)
		}
		return out
	}
	dbDir := t.TempDir()
	cliOn(owner, "database", "create", db,
		"--data-dir", dbDir,
		"--backend", "objstore", "--barrier-enabled",
		"--barrier-strategy", "passphrase",
		"--barrier-passphrase", "objstore-raft-database-barrier-passphrase")
	// The owner opened the database's objstore store: it recorded the
	// store's instance, the name of its bucket prefix.
	if raw, err := os.ReadFile(filepath.Join(adoptedStoreDir(t, dbDir, db), "QRDB-OBJSTORE-INSTANCE")); err != nil || len(bytes.TrimSpace(raw)) == 0 {
		t.Fatalf("objstore instance marker on the owner: %q, err %v", raw, err)
	}

	var listing string
	if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
		listing = cliOn(via, "database", "list")
		return strings.Contains(listing, db)
	}) {
		t.Fatalf("database list on node %d never named %s: %s", via+1, db, listing)
	}

	for _, tr := range fwdTransports {
		t.Run(tr.name()+"/writes and reads through another node reach the owner", func(t *testing.T) {
			key, value := tr.name()+"-via", "v-"+tr.name()
			var a fwdAnswer
			if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
				a = tr.put(t, c, via, fwdAsSystem, db, key, value)
				return a.ok
			}) || (tr.reportsServedBy() && a.servedBy == "") {
				t.Fatalf("put through node %d = %s, served by %q; want it forwarded to the owner", via+1, a.detail, a.servedBy)
			}
			if a := tr.get(t, c, via, fwdAsSystem, db, key); !a.ok || a.value != value || (tr.reportsServedBy() && a.servedBy == "") {
				t.Fatalf("get through node %d = %s %q, served by %q; want %q forwarded", via+1, a.detail, a.value, a.servedBy, value)
			}
			if a := tr.get(t, c, owner, fwdAsSystem, db, key); !a.ok || a.value != value || a.servedBy != "" {
				t.Fatalf("get from the owner = %s %q, served by %q; want %q served directly", a.detail, a.value, a.servedBy, value)
			}
		})
	}

	c.stop(t, owner)
	for _, tr := range fwdTransports {
		t.Run(tr.name()+"/with the owner down another node names it", func(t *testing.T) {
			var a fwdAnswer
			if !pollUntil(30*time.Second, 200*time.Millisecond, func() bool {
				a = tr.get(t, c, via, fwdAsSystem, db, tr.name()+"-via")
				if a.ok {
					t.Fatalf("get with the owner down succeeded (%s %q); another node must never serve it", a.detail, a.value)
				}
				return a.unavailable && a.refusal == nil && strings.Contains(a.detail, ownerUnavailableText)
			}) {
				t.Fatalf("get with the owner down = %s; want the unavailable owner error", a.detail)
			}
			if !strings.Contains(a.detail, ownerAddr) {
				t.Fatalf("owner error %s does not name the owner %s", a.detail, ownerAddr)
			}
		})
	}
}
