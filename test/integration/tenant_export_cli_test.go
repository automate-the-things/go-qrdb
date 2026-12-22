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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Key file names inside each node's --backup-key-dir.
const (
	tenantBundleSigningKeyFile = "sign.key"
	tenantBundleTrustFile      = "exporter.pub"
)

// TestTenantExportImport_CLI moves tenants between two deployments through
// the CLI: node A exports, node B imports. A signs its bundles and trusts
// nobody; B trusts A's public key. On B, a tampered bundle and a bundle B
// signed itself are refused and leave nothing behind, then the good bundle
// imports, on each isolation rung: prefix on a multi-protocol node, and
// barrier, volume and raft on a volume-pool node. The imported tenant is
// exported again from B and every database's key-value pairs are compared
// with A's bundle.
func TestTenantExportImport_CLI(t *testing.T) {
	t.Parallel()

	aSigner := generateTenantBundleSigner(t)
	bSigner := generateTenantBundleSigner(t)

	// Both deployments hold the same 32-byte KEK file, so B unwraps the
	// bundle key A wrapped.
	aDir := t.TempDir()
	keyRef := writeIntegrationKeyFile(t, aDir, 7)
	writeTenantBundleKeyFile(t, aDir, tenantBundleSigningKeyFile, aSigner.MarshalSigningKey())

	bDir := t.TempDir()
	if got := writeIntegrationKeyFile(t, bDir, 7); got != keyRef {
		t.Fatalf("key file name on B = %q, want %q", got, keyRef)
	}
	writeTenantBundleKeyFile(t, bDir, tenantBundleSigningKeyFile, bSigner.MarshalSigningKey())
	writeTenantBundleKeyFile(t, bDir, tenantBundleTrustFile, aSigner.PublicKey())

	bArgs := []string{
		"--backup-key-dir", bDir,
		"--tenant-bundle-signing-key", tenantBundleSigningKeyFile,
		"--tenant-bundle-trust", tenantBundleTrustFile,
	}
	nodeA := startMultiProtocolNodeWithArgs(t, "mvcc",
		"--backup-key-dir", aDir,
		"--tenant-bundle-signing-key", tenantBundleSigningKeyFile)
	nodeB := startMultiProtocolNodeWithArgs(t, "mvcc", bArgs...)
	poolB := startTenantEntitlementNodeWithArgs(t, nil, bArgs...)

	x := &tenantTransfer{
		a:        nodeA,
		keyRef:   keyRef,
		aPub:     aSigner.PublicKey(),
		bPub:     bSigner.PublicKey(),
		bSigned:  newTenantBundleService(t, bDir, bSigner, nil),
		verifier: newTenantBundleService(t, aDir, nil, [][]byte{aSigner.PublicKey(), bSigner.PublicKey()}),
	}

	for i, rc := range []struct {
		rung string
		node *multiProtoNode
	}{
		{"prefix", nodeB},
		{"barrier", poolB},
		{"volume", poolB},
		{"raft", poolB},
	} {
		// Each rung drives a different CLI transport.
		proto := multiProtocols[i%len(multiProtocols)]
		t.Run(rc.rung, func(t *testing.T) {
			x.testRung(t, rc.node, proto, rc.rung)
		})
	}
}

// tenantTransfer is the state TestTenantExportImport_CLI's rungs share.
type tenantTransfer struct {
	a      *multiProtoNode
	keyRef string
	aPub   []byte
	bPub   []byte
	// bSigned exports in-process with B's signing key: a bundle B signed
	// itself, which B's own trust set does not hold.
	bSigned *service.BackupService
	// verifier opens bundles signed by A or B in-process, to read the
	// key-value pairs each database carries.
	verifier *service.BackupService
}

func (x *tenantTransfer) testRung(t *testing.T, b *multiProtoNode, proto multiProtocol, rung string) {
	t.Helper()
	ctx := context.Background()

	suffix := fmt.Sprintf("%s-%d", rung, time.Now().UnixNano())
	tenantID := "xfer-" + suffix

	// On A: a prefix tenant with two databases holding known pairs.
	createTenant(t, x.a, proto, tenantID, "Transfer "+rung, "prefix", false)
	certPath, keyPath := provisionTenantIdentity(t, x.a, tenantID, "kv-user", dataPlanePermissions)
	conn := tenantCLIArgsForProto(x.a, proto, certPath, keyPath)
	pairs := map[string]map[string]string{
		"orders-" + suffix: {"order-1": "widget", "order-2": "gadget"},
		"ledger-" + suffix: {"entry-1": "credit 10"},
	}
	for db, kvs := range pairs {
		if out, err := runQRDB(t, x.a.cli, conn, "database", "create", db, "--backend", "pebble"); err != nil {
			t.Fatalf("[%s] database create %s on A: %v\noutput: %s", proto.name, db, err, out)
		}
		for k, v := range kvs {
			if out, err := runQRDBRetryingUnavailable(t, x.a.cli, conn, "--database", db, "kv", "put", k, v); err != nil {
				t.Fatalf("[%s] kv put %s into %s on A: %v\noutput: %s", proto.name, k, db, err, out)
			}
		}
	}
	// A bulk database of incompressible values puts the bundle above the
	// 4 MiB cap on one message of every transport, so the export and the
	// import travel as chunked transfers.
	bulkDB := "bulk-" + suffix
	bulkCount := loadBulkDatabase(t, x.a, conn, proto, bulkDB)
	wantDBs := make([]string, 0, len(pairs)+1)
	for db := range pairs {
		wantDBs = append(wantDBs, db)
	}
	wantDBs = append(wantDBs, bulkDB)
	slices.Sort(wantDBs)

	// Export from A.
	work := t.TempDir()
	bundlePath := filepath.Join(work, "tenant.bundle")
	out, err := runCLIProto(t, x.a, proto, "backup", "export-tenant",
		"--tenant", tenantID, "--output", bundlePath, "--encryption-key-file", x.keyRef)
	if err != nil {
		t.Fatalf("[%s] export-tenant on A: %v\noutput: %s", proto.name, err, out)
	}
	if got := exportedDatabases(out); !slices.Equal(got, wantDBs) {
		t.Fatalf("[%s] export-tenant databases = %v, want %v\noutput: %s", proto.name, got, wantDBs, out)
	}
	aBundle, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatalf("read A's bundle: %v", err)
	}
	if len(aBundle) <= bulkBundleFloor {
		t.Fatalf("[%s] A's bundle is %d bytes, want more than %d: the transfer must exceed one message", proto.name, len(aBundle), bulkBundleFloor)
	}
	decoded, err := service.DecodeTenantBundle(aBundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle(A's bundle): %v", err)
	}
	if decoded.TenantID != tenantID || !bytes.Equal(decoded.SignerPublicKey, x.aPub) {
		t.Fatalf("A's bundle: tenant %q, signed by A = %v; want tenant %q signed by A",
			decoded.TenantID, bytes.Equal(decoded.SignerPublicKey, x.aPub), tenantID)
	}

	// On B, first a tampered bundle: its last byte, inside the last
	// database's ciphertext, is flipped.
	tampered := append([]byte(nil), aBundle...)
	tampered[len(tampered)-1] ^= 0x01
	tamperedPath := filepath.Join(work, "tampered.bundle")
	writeBundleFile(t, tamperedPath, tampered)
	out, err = importTenantCLI(t, b, proto, tamperedPath, rung)
	if err == nil {
		t.Fatalf("[%s] import of a tampered bundle succeeded\noutput: %s", proto.name, out)
	}
	if strings.Contains(out, service.TenantBundleUntrustedSigner) {
		t.Fatalf("[%s] tampered bundle refused as untrusted; A is trusted, the refusal must be the tampering\noutput: %s", proto.name, out)
	}
	assertTenantAbsent(t, b, proto, tenantID, "after the tampered bundle")

	// Then a bundle B signed itself, for the same tenant: B's trust set
	// holds only A.
	selfSigned, err := x.bSigned.ExportTenant(ctx, &tenantBundleMemSource{
		tenantID: tenantID,
		dbs:      map[string][]byte{"orders-" + suffix: []byte("self-signed")},
	}, service.ExportTenantOptions{
		TenantID:   tenantID,
		TenantName: "Transfer " + rung,
		Isolation:  tenant.IsolationPrefix,
		KeyRef:     x.keyRef,
	})
	if err != nil {
		t.Fatalf("export a B-signed bundle in-process: %v", err)
	}
	selfSignedPath := filepath.Join(work, "self-signed.bundle")
	writeBundleFile(t, selfSignedPath, selfSigned.Bundle)
	out, err = importTenantCLI(t, b, proto, selfSignedPath, rung)
	if err == nil {
		t.Fatalf("[%s] import of a B-signed bundle succeeded\noutput: %s", proto.name, out)
	}
	if !strings.Contains(out, "not in the trust set") {
		t.Fatalf("[%s] B-signed bundle: want a %q refusal\noutput: %s", proto.name, "not in the trust set", out)
	}
	assertTenantAbsent(t, b, proto, tenantID, "after the B-signed bundle")

	// On a dedicated rung, the good bundle with auto-unseal off: the
	// barrier would be self-managed, sealed until its admin initialises it,
	// so the import is refused up front, naming the staged import it needs.
	if rung != string(tenant.IsolationPrefix) {
		out, err = importTenantCLIUnseal(t, b, proto, bundlePath, rung, false)
		if err == nil {
			t.Fatalf("[%s] import onto a self-managed %s barrier succeeded\noutput: %s", proto.name, rung, out)
		}
		if !strings.Contains(out, "staged import") {
			t.Fatalf("[%s] self-managed %s import: want a refusal naming the staged import\noutput: %s", proto.name, rung, out)
		}
		assertTenantAbsent(t, b, proto, tenantID, "after the self-managed import")
	}

	// Then the good bundle imports on the rung.
	out, err = importTenantCLI(t, b, proto, bundlePath, rung, "--output", "json")
	if err != nil {
		t.Fatalf("[%s] import-tenant on B (isolation %s): %v\noutput: %s", proto.name, rung, err, out)
	}
	var imported struct {
		TenantID  string   `json:"tenant_id"`
		Isolation string   `json:"isolation"`
		Databases []string `json:"databases"`
		Admin     *struct {
			Username string `json:"username"`
			CertPEM  string `json:"cert_pem"`
		} `json:"admin"`
	}
	if err := json.Unmarshal([]byte(out), &imported); err != nil {
		t.Fatalf("[%s] import-tenant JSON: %v\noutput: %s", proto.name, err, out)
	}
	if imported.Admin == nil || imported.Admin.Username != "import-admin" || imported.Admin.CertPEM == "" {
		t.Fatalf("[%s] import-tenant did not enroll the first admin import-admin with a certificate\noutput: %s", proto.name, out)
	}
	if imported.TenantID != tenantID || !strings.EqualFold(imported.Isolation, rung) || !slices.Equal(imported.Databases, wantDBs) {
		t.Fatalf("[%s] import-tenant = tenant %q isolation %q databases %v; want %q %q %v",
			proto.name, imported.TenantID, imported.Isolation, imported.Databases, tenantID, rung, wantDBs)
	}

	// Content: re-export the tenant from B and compare each database's
	// pairs with A's bundle.
	reexportPath := filepath.Join(work, "reexport.bundle")
	out, err = runCLIProto(t, b, proto, "backup", "export-tenant",
		"--tenant", tenantID, "--output", reexportPath, "--encryption-key-file", x.keyRef)
	if err != nil {
		t.Fatalf("[%s] export-tenant on B: %v\noutput: %s", proto.name, err, out)
	}
	bBundle, err := os.ReadFile(reexportPath)
	if err != nil {
		t.Fatalf("read B's bundle: %v", err)
	}
	reDecoded, err := service.DecodeTenantBundle(bBundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle(B's bundle): %v", err)
	}
	if reDecoded.TenantID != tenantID || !bytes.Equal(reDecoded.SignerPublicKey, x.bPub) {
		t.Fatalf("B's bundle: tenant %q, signed by B = %v; want tenant %q signed by B",
			reDecoded.TenantID, bytes.Equal(reDecoded.SignerPublicKey, x.bPub), tenantID)
	}

	aPairs := x.openBundle(t, aBundle)
	bPairs := x.openBundle(t, bBundle)
	if got := sortedKeys(aPairs); !slices.Equal(got, wantDBs) {
		t.Fatalf("A's bundle databases = %v, want %v", got, wantDBs)
	}
	if got := sortedKeys(bPairs); !slices.Equal(got, wantDBs) {
		t.Fatalf("B's re-export databases = %v, want %v", got, wantDBs)
	}
	if got := len(aPairs[bulkDB]); got != bulkCount {
		t.Fatalf("A's bundle database %s holds %d pairs, want the %d imported", bulkDB, got, bulkCount)
	}
	for _, db := range wantDBs {
		// The comparison is not vacuous: A's bundle carries every pair put.
		for k, v := range pairs[db] {
			if !snapshotHolds(aPairs[db], k, v) {
				t.Fatalf("A's bundle database %s does not carry the pair put under %q; it holds %s", db, k, describePairs(aPairs[db]))
			}
		}
		if len(aPairs[db]) != len(bPairs[db]) {
			t.Fatalf("database %s: A's bundle has %d pairs, B's re-export %d", db, len(aPairs[db]), len(bPairs[db]))
		}
		for i := range aPairs[db] {
			if !bytes.Equal(aPairs[db][i].key, bPairs[db][i].key) || !bytes.Equal(aPairs[db][i].value, bPairs[db][i].value) {
				t.Fatalf("database %s: pair %d differs between A's bundle and B's re-export (key %q vs %q)",
					db, i, aPairs[db][i].key, bPairs[db][i].key)
			}
		}
	}
}

// bulkBundleFloor is the 4 MiB cap on one message of every transport.
const bulkBundleFloor = 4 << 20

// loadBulkDatabase creates db on node and fills it through the CLI's
// chunked batch import with 80 values of 64 KiB of random bytes each,
// base64-encoded, and returns the number of pairs.
func loadBulkDatabase(t *testing.T, node *multiProtoNode, conn []string, proto multiProtocol, db string) int {
	t.Helper()
	if out, err := runQRDB(t, node.cli, conn, "database", "create", db, "--backend", "pebble"); err != nil {
		t.Fatalf("[%s] database create %s on A: %v\noutput: %s", proto.name, db, err, out)
	}
	const count = 80
	var buf bytes.Buffer
	raw := make([]byte, 64<<10)
	for i := 0; i < count; i++ {
		if _, err := rand.Read(raw); err != nil {
			t.Fatalf("rand: %v", err)
		}
		line, err := json.Marshal(map[string]string{"id": fmt.Sprintf("bulk-%03d", i), "payload": base64.StdEncoding.EncodeToString(raw)})
		if err != nil {
			t.Fatalf("marshal bulk record: %v", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	path := filepath.Join(t.TempDir(), "bulk.ndjson")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write bulk file: %v", err)
	}
	out, err := runQRDB(t, node.cli, conn, "--database", db, "--output", "json", "batch", "import",
		"--file", path, "--format", "ndjson", "--key-field", "id", "--value-mode", "field", "--value-field", "payload")
	if err != nil {
		t.Fatalf("[%s] batch import into %s on A: %v\noutput: %s", proto.name, db, err, out)
	}
	var result struct {
		Succeeded int `json:"succeeded"`
		Failed    int `json:"failed"`
	}
	if err := json.Unmarshal([]byte(out), &result); err != nil {
		t.Fatalf("[%s] batch import JSON: %v\noutput: %s", proto.name, err, out)
	}
	if result.Succeeded != count || result.Failed != 0 {
		t.Fatalf("[%s] batch import into %s: %d succeeded, %d failed; want %d and 0\noutput: %s", proto.name, db, result.Succeeded, result.Failed, count, out)
	}
	return count
}

// openBundle opens a bundle in-process and returns each database's pairs.
func (x *tenantTransfer) openBundle(t *testing.T, bundle []byte) map[string][]tenantSnapshotPair {
	t.Helper()
	rec := &tenantBundleRecorder{dbs: map[string][]byte{}}
	if _, err := x.verifier.ImportTenant(context.Background(), rec, service.ImportTenantOptions{
		Bundle:    bundle,
		Isolation: tenant.IsolationPrefix,
	}); err != nil {
		t.Fatalf("open bundle in-process: %v", err)
	}
	out := make(map[string][]tenantSnapshotPair, len(rec.dbs))
	for db, snap := range rec.dbs {
		out[db] = decodeTenantSnapshotPairs(t, db, snap)
	}
	return out
}

// importTenantCLI runs backup import-tenant on node over proto, naming
// the imported tenant's first admin with the flags tenant create takes: a
// CSR-enrolled admin, and on a dedicated rung the system-managed
// auto-unseal mode the entitlement node grants. A raft rung starts the
// tenant's shard, so the request gets the tenant create's response bound
// rather than the harness's default timeout.
func importTenantCLI(t *testing.T, node *multiProtoNode, proto multiProtocol, bundlePath, rung string, extra ...string) (string, error) {
	t.Helper()
	return importTenantCLIUnseal(t, node, proto, bundlePath, rung, rung != string(tenant.IsolationPrefix), extra...)
}

// importTenantCLIUnseal is importTenantCLI with the barrier's auto-unseal
// mode chosen by the caller: off leaves a dedicated rung's barrier
// self-managed.
func importTenantCLIUnseal(t *testing.T, node *multiProtoNode, proto multiProtocol, bundlePath, rung string, autoUnseal bool, extra ...string) (string, error) {
	t.Helper()
	args := append(append([]string{}, node.cliArgsFor(proto)...), extra...)
	args = append(args, "backup", "import-tenant", "--input", bundlePath, "--isolation", rung,
		"--timeout", tenantCreateResponseBound.String())
	args = append(args, adminCSRArgsForTenant(t, node, proto, "import-admin")...)
	if autoUnseal {
		args = append(args, "--barrier-auto-unseal")
	}
	return runCLIWithin(t, tenantCreateResponseBound+cliWaitDelay, node.cli, args...)
}

// assertTenantAbsent fails when node lists tenantID: a refused import
// must leave nothing behind.
func assertTenantAbsent(t *testing.T, node *multiProtoNode, proto multiProtocol, tenantID, when string) {
	t.Helper()
	out, err := runCLIProto(t, node, proto, "tenant", "list")
	if err != nil {
		t.Fatalf("[%s] tenant list %s: %v\noutput: %s", proto.name, when, err, out)
	}
	if strings.Contains(out, tenantID) {
		t.Fatalf("[%s] tenant %s exists on B %s; a refused import must leave nothing behind\noutput: %s", proto.name, tenantID, when, out)
	}
}

// exportedDatabases reads the "Databases:" line of export-tenant's table
// output.
func exportedDatabases(out string) []string {
	for line := range strings.Lines(out) {
		rest, ok := strings.CutPrefix(strings.TrimSpace(line), "Databases:")
		if !ok {
			continue
		}
		var dbs []string
		for name := range strings.SplitSeq(rest, ",") {
			if name = strings.TrimSpace(name); name != "" {
				dbs = append(dbs, name)
			}
		}
		return dbs
	}
	return nil
}

func generateTenantBundleSigner(t *testing.T) *service.TenantBundleSigner {
	t.Helper()
	s, err := service.GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	return s
}

func writeTenantBundleKeyFile(t *testing.T, dir, name string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatalf("write key file %s: %v", name, err)
	}
}

func writeBundleFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write bundle %s: %v", filepath.Base(path), err)
	}
}

// newTenantBundleService is an in-process BackupService over keyDir with
// the given signer and trust set.
func newTenantBundleService(t *testing.T, keyDir string, signer *service.TenantBundleSigner, trusted [][]byte) *service.BackupService {
	t.Helper()
	svc, err := service.NewBackupService(nil, service.WithKeyDir(keyDir), service.WithTenantBundleSigning(signer, trusted))
	if err != nil {
		t.Fatalf("NewBackupService: %v", err)
	}
	bs, ok := svc.(*service.BackupService)
	if !ok {
		t.Fatalf("NewBackupService returned %T, want *service.BackupService", svc)
	}
	return bs
}

// tenantBundleMemSource is an in-memory service.TenantDatabaseSource.
type tenantBundleMemSource struct {
	tenantID string
	dbs      map[string][]byte
}

func (m *tenantBundleMemSource) ListTenantDatabases(_ context.Context, tenantID string) ([]string, error) {
	if tenantID != m.tenantID {
		return nil, nil
	}
	return sortedKeys(m.dbs), nil
}

func (m *tenantBundleMemSource) SnapshotTenantDatabase(_ context.Context, _, database string) ([]byte, error) {
	return m.dbs[database], nil
}

// tenantBundleRecorder is a service.TenantImportTarget that keeps each
// database's snapshot.
type tenantBundleRecorder struct {
	dbs map[string][]byte
}

func (r *tenantBundleRecorder) CreateImportedTenant(ctx context.Context, _, _ string, _ tenant.IsolationType, _ *service.OnboardTenantRequest, restore, _ func(context.Context) error) (*service.OnboardTenantResult, error) {
	if err := restore(ctx); err != nil {
		return nil, err
	}
	return &service.OnboardTenantResult{}, nil
}

func (r *tenantBundleRecorder) RestoreTenantDatabase(_ context.Context, _, database string, data []byte) error {
	r.dbs[database] = append([]byte(nil), data...)
	return nil
}

func (r *tenantBundleRecorder) DropImportedDatabases(context.Context, string, []string) error {
	return nil
}

type tenantSnapshotPair struct {
	key, value []byte
}

// decodeTenantSnapshotPairs reads a tenant database snapshot: a version
// byte, a length-prefixed JSON header, a big-endian uint64 pair count,
// then each pair's length-prefixed key and value (uint32 big-endian
// lengths) and its big-endian uint64 lease id, in the backend's key order.
func decodeTenantSnapshotPairs(t *testing.T, db string, data []byte) []tenantSnapshotPair {
	t.Helper()
	fail := func(what string) {
		t.Helper()
		t.Fatalf("database %s snapshot: %s", db, what)
	}
	if len(data) < 1 {
		fail("empty")
	}
	rest := data[1:]
	next := func() []byte {
		t.Helper()
		if len(rest) < 4 {
			fail("truncated length")
		}
		n := binary.BigEndian.Uint32(rest)
		if uint64(len(rest)-4) < uint64(n) {
			fail("truncated field")
		}
		field := rest[4 : 4+n]
		rest = rest[4+n:]
		return field
	}
	_ = next() // header
	if len(rest) < 8 {
		fail("truncated count")
	}
	count := binary.BigEndian.Uint64(rest)
	rest = rest[8:]
	pairs := make([]tenantSnapshotPair, 0, min(count, 1024))
	for range count {
		k := next()
		v := next()
		if len(rest) < 8 {
			fail("truncated lease")
		}
		rest = rest[8:]
		pairs = append(pairs, tenantSnapshotPair{key: k, value: v})
	}
	if len(rest) != 0 {
		fail("trailing bytes")
	}
	return pairs
}

// snapshotHolds reports whether a pair whose key ends in key carries
// value: the backend's stored key may carry the tenant's prefix and the
// stored value the database's encoding around it.
func snapshotHolds(pairs []tenantSnapshotPair, key, value string) bool {
	for _, p := range pairs {
		if bytes.HasSuffix(p.key, []byte(key)) && bytes.Contains(p.value, []byte(value)) {
			return true
		}
	}
	return false
}

// describePairs names a snapshot's stored keys and value sizes for a
// failure message; the values themselves are not printed.
func describePairs(pairs []tenantSnapshotPair) string {
	parts := make([]string, 0, len(pairs))
	for _, p := range pairs {
		parts = append(parts, fmt.Sprintf("%q (%d-byte value)", p.key, len(p.value)))
	}
	return fmt.Sprintf("%d pair(s): %s", len(pairs), strings.Join(parts, ", "))
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
