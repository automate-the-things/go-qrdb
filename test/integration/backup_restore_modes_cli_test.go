//go:build integration

package integration_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestBackupRestore_CLI_StandaloneAndRaft drives `qrdb backup` on every
// transport against a raft node and a standalone node that share one
// backup directory: each backs up, restores onto an emptied node of its own
// mode at boot and reads every key back on every transport; an online
// restore onto the node that still holds the data is refused; a backup
// taken in the other run mode is refused.
func TestBackupRestore_CLI_StandaloneAndRaft(t *testing.T) {
	backupDir := t.TempDir()

	// --- raft: write, back up, refusals -------------------------------------
	raftPool, saPool := t.TempDir(), t.TempDir()
	// Self-issued TLS (ruling 109): the node's own cluster CA is the tenant
	// ceremony CA armTenantRecovery's holder enrolment signs with.
	raft := startSelfIssuedCAMultiProtocolNodeWithConfig(t, standaloneBarrierTenantYAML(raftPool), "--backup-dir", backupDir)
	raftKey := writeIntegrationKeyFile(t, raft.backupKeyDir, 0x21)
	raftSeed := seedEveryProto(t, raft, "raft-")
	// A barrier tenant is placed on a catalog pool: register the node's
	// configured "default" pool before the tenant is created.
	createVolumePoolCLI(t, raft.cli, raft.cliArgsFor(multiProtocols[0]), "default")
	raftTenant := seedBarrierTenant(t, raft, multiProtocols[0], "bkr-raft")
	// The tenant's own recovery holders are its key material for a disaster
	// recovery (plan 1777 F18, option (b)): the raft backup carries its
	// root key sealed under their recovery domain, never under the operator.
	raftHolders := armTenantRecovery(t, raft, multiProtocols[0], raftTenant)
	var raftID string
	for _, proto := range multiProtocols {
		raftID = backupCreateEncrypted(t, raft, proto, raftKey)

		out, err := runCLIProto(t, raft, proto, "backup", "create",
			"--destination", "/backups/raft-db", "--database", "default",
			"--encryption", "aes256", "--encryption-key-file", raftKey)
		expectRefused(t, proto, "raft backup create --database", out, err, "is not accepted in mode")

		out, err = runCLIProto(t, raft, proto, "backup", "restore", "--id", raftID)
		expectRefused(t, proto, "raft online restore", out, err, "refused")
	}
	raft.stop(t)

	// --- standalone: write, back up, refusals -------------------------------
	sa := startStandaloneModeNodeWithConfig(t, "pebble", standaloneBarrierTenantYAML(saPool),
		"--backup-dir", backupDir, "--backup-key-dir", raft.backupKeyDir)
	saSeed := seedEveryProto(t, sa, "standalone-")
	createVolumePoolCLI(t, sa.cli, sa.cliArgsFor(multiProtocols[0]), "default")
	saTenant := seedBarrierTenant(t, sa, multiProtocols[0], "bkr-standalone")
	var saID string
	for _, proto := range multiProtocols {
		saID = backupCreateEncrypted(t, sa, proto, raftKey)

		out, err := runCLIProto(t, sa, proto, "--output", "json", "backup", "create",
			"--destination", "/backups/standalone-db-"+proto.name, "--database", "system",
			"--encryption", "aes256", "--encryption-key-file", raftKey)
		if err != nil {
			t.Fatalf("[%s] standalone backup create --database default: %v\noutput: %s", proto.name, err, out)
		}

		out, err = runCLIProto(t, sa, proto, "backup", "restore", "--id", saID)
		expectRefused(t, proto, "standalone restore onto a non-empty node", out, err, "is not empty")

		out, err = runCLIProto(t, sa, proto, "backup", "restore", "--id", raftID)
		expectRefused(t, proto, "standalone restore of a raft backup", out, err, "cannot be restored on a node in mode")
	}

	// --- standalone: boot restore onto an emptied node ----------------------
	sa.stop(t)
	assertBackupHasNoPlaintext(t, backupDir, raftTenant.value)
	assertBackupHasNoPlaintext(t, backupDir, saTenant.value)
	t.Run("standalone-boot-restore", func(t *testing.T) {
		emptyDir(t, saPool)
		bootRestoreEmptied(t, sa, saID, false)
		assertSeedEveryProto(t, sa, saSeed)
		for _, proto := range multiProtocols {
			assertTenantReadback(t, sa, proto, saTenant)
		}
		sa.stop(t)
	})

	// --- raft: boot restore onto an emptied node, cross-mode refusal --------
	t.Run("raft-boot-restore", func(t *testing.T) {
		bootRestoreEmptied(t, raft, raftID, true)
		assertSeedEveryProto(t, raft, raftSeed)
		// The wiped node's system barrier is new, so the tenant's barrier
		// opens only with its recovery holders' shares.
		recoverTenantBarrier(t, raft, multiProtocols[0], raftTenant.tenantID, raftHolders)
		for _, proto := range multiProtocols {
			assertTenantReadback(t, raft, proto, raftTenant)
		}
		for _, proto := range multiProtocols {
			out, err := runCLIProto(t, raft, proto, "backup", "restore", "--id", saID)
			expectRefused(t, proto, "raft restore of a standalone backup", out, err, "cannot be restored on a node in mode")
		}
	})
}

// emptyDir removes everything under dir and keeps dir itself.
func emptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			t.Fatalf("empty %s: %v", dir, err)
		}
	}
}

// TestBackupRestore_CLI_StandaloneTenantsAndDatabases drives `qrdb backup`
// on every transport against a standalone node that holds a populated
// barrier-isolated tenant and a second system database. Every write the
// node acknowledged before `backup create` returned is in the backup; an
// online restore of that tenant (--tenant) and of that database
// (--database) onto a second, empty standalone node succeeds; the
// database's keys read back there, and the tenant's restored unit is no
// longer empty (a second restore of it is refused as non-empty).
func TestBackupRestore_CLI_StandaloneTenantsAndDatabases(t *testing.T) {
	backupDir := t.TempDir()
	keyDir := t.TempDir()
	key := writeIntegrationKeyFile(t, keyDir, 0x31)
	// dst trusts the same CA as src, so the tenant identity src issued
	// authenticates on dst once the restore has carried its account.
	ca := generateTestCA(t)
	start := func() *multiProtoNode {
		n := startStandaloneModeNodeWithCA(t, ca, "pebble", standaloneBarrierTenantYAML(t.TempDir()),
			"--backup-dir", backupDir, "--backup-key-dir", keyDir)
		createVolumePoolCLI(t, n.cli, n.cliArgsFor(multiProtocols[0]), "default")
		return n
	}
	src := start()
	dst := start()

	for _, proto := range multiProtocols {
		tenantID := "bkt-" + proto.name
		dbName := "sales_" + proto.name

		// A barrier-isolated tenant with data in its own store, written
		// through a tenant identity granted kv.
		seed := seedBarrierTenant(t, src, proto, tenantID)

		// A second system database, written right before the backup: the
		// acknowledged writes are in the capture.
		if out, err := runCLIProto(t, src, proto, "database", "create", dbName, "--backend", "pebble"); err != nil {
			t.Fatalf("[%s] database create %s: %v\noutput: %s", proto.name, dbName, err, out)
		}
		dbSeed := map[string]string{}
		for i := 0; i < 5; i++ {
			k, v := fmt.Sprintf("db-key-%d", i), fmt.Sprintf("db-value-%d", i)
			if out, err := runCLIProto(t, src, proto, "--database", dbName, "kv", "put", k, v); err != nil {
				t.Fatalf("[%s] kv put %s in %s: %v\noutput: %s", proto.name, k, dbName, err, out)
			}
			dbSeed[k] = v
		}
		id := backupCreateEncrypted(t, src, proto, key)
		assertBackupHasNoPlaintext(t, backupDir, seed.value)

		// Online restore of the tenant onto the empty node.
		if out, err := runCLIProto(t, dst, proto, "backup", "restore", "--id", id, "--tenant", tenantID); err != nil {
			t.Fatalf("[%s] online restore --tenant %s: %v\noutput: %s", proto.name, tenantID, err, out)
		}
		if out, err := runCLIProto(t, dst, proto, "tenant", "get", tenantID); err != nil || !strings.Contains(out, tenantID) {
			t.Fatalf("[%s] tenant get %s after the restore: %v\noutput: %s", proto.name, tenantID, err, out)
		}
		// The tenant's value came back, readable by the tenant's own
		// identity and not by dst's operator.
		assertTenantReadback(t, dst, proto, seed)
		out, err := runCLIProto(t, dst, proto, "backup", "restore", "--id", id, "--tenant", tenantID)
		expectRefused(t, proto, "second restore of the restored tenant", out, err, "is not empty")

		// Online restore of the database onto the node that lacks it.
		if out, err := runCLIProto(t, dst, proto, "backup", "restore", "--id", id, "--database", dbName); err != nil {
			t.Fatalf("[%s] online restore --database %s: %v\noutput: %s", proto.name, dbName, err, out)
		}
		for k, v := range dbSeed {
			out, err := runCLIProto(t, dst, proto, "--database", dbName, "kv", "get", k)
			if err != nil || strings.TrimSpace(out) != v {
				t.Fatalf("[%s] kv get %s in %s after the restore = %q (err=%v), want %q", proto.name, k, dbName, out, err, v)
			}
		}
	}
}

// seedEveryProto writes one key per transport and returns what it wrote.
func seedEveryProto(t *testing.T, n *multiProtoNode, prefix string) map[string]string {
	t.Helper()
	seed := map[string]string{}
	for _, proto := range multiProtocols {
		k, v := prefix+proto.name+"-key", prefix+proto.name+"-value"
		if out, err := runCLIProto(t, n, proto, "kv", "put", k, v); err != nil {
			t.Fatalf("[%s] kv put %s: %v\noutput: %s", proto.name, k, err, out)
		}
		seed[k] = v
	}
	return seed
}

// assertSeedEveryProto reads every seeded key back on every transport.
func assertSeedEveryProto(t *testing.T, n *multiProtoNode, seed map[string]string) {
	t.Helper()
	for _, proto := range multiProtocols {
		for k, v := range seed {
			out, err := runCLIProto(t, n, proto, "kv", "get", k)
			if err != nil || strings.TrimSpace(out) != v {
				t.Fatalf("[%s] kv get %s after restore = %q (err=%v), want %q", proto.name, k, out, err, v)
			}
		}
	}
}

// backupCreateEncrypted takes an encrypted backup over proto and returns its id.
func backupCreateEncrypted(t *testing.T, n *multiProtoNode, proto multiProtocol, keyFile string) string {
	t.Helper()
	out, err := runCLIProto(t, n, proto, "--output", "json", "backup", "create",
		"--destination", "/backups/modes-"+proto.name,
		"--encryption", "aes256", "--encryption-key-file", keyFile)
	if err != nil {
		t.Fatalf("[%s] backup create: %v\noutput: %s", proto.name, err, out)
	}
	var created backupInfoDisplay
	if jerr := json.Unmarshal([]byte(jsonObjectSuffix(out)), &created); jerr != nil {
		t.Fatalf("[%s] decode `backup create` JSON: %v\noutput: %s", proto.name, jerr, out)
	}
	if created.ID == "" || created.Status != "complete" || created.Encryption != "aes256" {
		t.Fatalf("[%s] backup create: got %+v, want a complete aes256 backup", proto.name, created)
	}
	return created.ID
}

func expectRefused(t *testing.T, proto multiProtocol, what, out string, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("[%s] %s unexpectedly succeeded, output: %s", proto.name, what, out)
	}
	if !strings.Contains(out, want) {
		t.Fatalf("[%s] %s: want %q in the refusal, got: %s", proto.name, what, want, out)
	}
}

// bootRestoreEmptied empties a stopped node's data dir and boots it with
// --restore-backup-id and the offline bootstrap flags (offlineBootstrapArgs):
// the boot initializes and unseals a fresh barrier and binds the harness
// admin, the restore runs, all before any listener; then every transport
// serves.
func bootRestoreEmptied(t *testing.T, n *multiProtoNode, backupID string, raft bool) {
	t.Helper()
	tlsFiles := selfIssuedTLSFiles(t, n)
	if err := os.RemoveAll(n.dataDir); err != nil {
		t.Fatalf("wipe data dir: %v", err)
	}
	// A self-issued-TLS node keeps its cluster CA across the wipe, as an
	// operator keeps a node's TLS identity when rebuilding it: a fresh CA
	// would refuse the restore admin certificate n.ca signs.
	if len(tlsFiles) > 0 {
		if err := os.MkdirAll(n.dataDir, 0o700); err != nil {
			t.Fatalf("recreate data dir: %v", err)
		}
		for name, data := range tlsFiles {
			if err := os.WriteFile(filepath.Join(n.dataDir, name), data, 0o600); err != nil {
				t.Fatalf("restore %s: %v", name, err)
			}
		}
	}
	bootstrap, certPath, keyPath := offlineBootstrapArgs(t, n.ca, n.passphrase)
	args := append(append(append([]string{}, n.startArgs...), "--restore-backup-id", backupID), bootstrap...)
	n.proc = startNode(t, n.bin, args, "[boot-restore "+backupID+"] ")
	waitForBarrierStatusReachable(t, n.ca, n.restPort, 90*time.Second)
	waitForSelfUnsealed(t, n.ca, n.restPort)
	n.clientCert, n.clientKey = certPath, keyPath
	if raft {
		waitForHealthy(t, n.dataDir, 90*time.Second)
	}
	waitForAdmin(t, n.ca.Pool, n.restPort, 90*time.Second)
	if raft {
		waitForLeaderViaAdmin(t, n.ca, []int{n.restPort}, 60*time.Second)
	}
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}
}

// selfIssuedTLSFiles returns the TLS material a node started without
// --tls-* files keeps in its data directory (clustertls.LoadFromDir's
// cached path), keyed by file name; nil for an operator-TLS node. The CA
// key is not among them: the daemon removed ca-key.pem once the key was in
// its system store, which the restored backup carries.
func selfIssuedTLSFiles(t *testing.T, n *multiProtoNode) map[string][]byte {
	t.Helper()
	for _, a := range n.startArgs {
		if strings.HasPrefix(a, "--tls-") {
			return nil
		}
	}
	files := make(map[string][]byte, 4)
	// enrollment-role is the node's own record that it generated this CA
	// (clusterenroll refuses cached CA material without it).
	for _, name := range []string{"ca.pem", "node-cert.pem", "node-key.pem", "enrollment-role"} {
		data, err := os.ReadFile(filepath.Join(n.dataDir, name))
		if err != nil {
			t.Fatalf("self-issued TLS file %s: %v", name, err)
		}
		files[name] = data
	}
	return files
}

// tenantSeed is one value a tenant identity wrote before a backup.
type tenantSeed struct {
	tenantID, key, value string
	cert, certKey        string
}

// seedBarrierTenant creates the barrier-isolated tenant tenantID on n,
// provisions an identity of it granted kv, and writes one key through that
// identity. The value names the tenant, so a scan for it is specific.
func seedBarrierTenant(t *testing.T, n *multiProtoNode, proto multiProtocol, tenantID string) tenantSeed {
	t.Helper()
	cert, keyPath := createTenantWithAdminCert(t, n, proto, tenantID, "Backup Tenant", "barrier", true, tenantID+"-admin")
	// The admin's account (and its mTLS binding) completes after the
	// create answers: wait for it before the tenant's first write.
	awaitTenantAdminID(t, n.restPort, tenantID, mtlsHTTPClientFromFiles(t, n.ca, cert, keyPath, 15*time.Second))
	// The admin holds the tenant's administrative grants, not kv: the data
	// goes in through a tenant identity granted kv.
	s := tenantSeed{tenantID: tenantID, key: "tenant-key", value: "tenant-value-of-" + tenantID}
	s.cert, s.certKey = n.ca.generateClientCertForTenant(t, tenantID)
	// It also enrols the tenant's recovery holders and generates their
	// recovery key (armTenantRecovery).
	provisionTenantIdentityFor(t, n, tenantID, "bk-data-"+tenantID, []string{"kv:put", "kv:get",
		"tenant_barrier:officer_register", "tenant_barrier:officer_list", "tenant_barrier:rekey"}, s.cert)
	tconn := tenantCLIArgsForProto(n, proto, s.cert, s.certKey)
	if out, err := runCLI(t, n.cli, append(tconn, "kv", "put", s.key, s.value)...); err != nil {
		t.Fatalf("[%s] tenant %s kv put: %v\noutput: %s", proto.name, tenantID, err, out)
	}
	return s
}

// assertTenantReadback reads the seed back on n over proto: the tenant's own
// identity gets the value, and n's operator identity does not.
func assertTenantReadback(t *testing.T, n *multiProtoNode, proto multiProtocol, s tenantSeed) {
	t.Helper()
	tconn := tenantCLIArgsForProto(n, proto, s.cert, s.certKey)
	out, err := runCLI(t, n.cli, append(tconn, "kv", "get", s.key)...)
	if err != nil || strings.TrimSpace(out) != s.value {
		t.Fatalf("[%s] tenant %s kv get %s after the restore = %q (err=%v), want %q", proto.name, s.tenantID, s.key, out, err, s.value)
	}
	out, err = runCLIProto(t, n, proto, "kv", "get", s.key)
	if err == nil || strings.Contains(out, s.value) {
		t.Fatalf("[%s] operator kv get %s after the restore of tenant %s = %q (err=%v), want a refusal without the tenant's value", proto.name, s.key, s.tenantID, out, err)
	}
}

// armTenantRecovery enrolls two recovery holders on tenantID's barrier,
// splits a 2-of-2 recovery key to them and claims each holder's envelope
// over the holder's own mTLS identity.
func armTenantRecovery(t *testing.T, n *multiProtoNode, proto multiProtocol, s tenantSeed) []*officer {
	t.Helper()
	dir := t.TempDir()
	tenantID := s.tenantID
	conn := tenantCLIArgsForProto(n, proto, s.cert, s.certKey)
	holders := make([]*officer, 0, 2)
	for _, name := range []string{"rec-a", "rec-b"} {
		csrPath, key := generateOfficerCSR(t, dir, name)
		stdout, stderr, err := runCLISplit(t, n.cli, append(append([]string{}, conn...), "--output", "json",
			"tenant", "barrier-officer", "register", "--tenant-id", tenantID, "--domain", "recovery",
			"--username", name, "--csr-file", csrPath)...)
		if err != nil {
			t.Fatalf("[%s] tenant %s recovery holder %s register: %v\nstdout: %s\nstderr: %s", proto.name, tenantID, name, err, stdout, stderr)
		}
		var resp transport.OfficerRegisterResponse
		decodeJSON(t, stdout, &resp)
		hc, hk := writeOfficerKeyPair(t, dir, name, key, []byte(resp.CertPEM))
		holders = append(holders, &officer{username: name, key: key, certPath: hc, keyPath: hk})
	}
	if out, err := runCLI(t, n.cli, append(append([]string{}, conn...),
		"tenant", "barrier", "recovery", "generate", "--tenant-id", tenantID, "--threshold", "2")...); err != nil {
		t.Fatalf("[%s] tenant %s barrier recovery generate: %v\noutput: %s", proto.name, tenantID, err, out)
	}
	for _, h := range holders {
		h.envelope = filepath.Join(dir, h.username+"-recovery.env")
		if out, err := runAsTenantOfficer(t, n, proto, h, "tenant", "barrier-officer", "claim", "--tenant-id", tenantID,
			"--domain", "recovery", "--username", h.username, "--key", h.keyPath, "--out", h.envelope); err != nil {
			t.Fatalf("[%s] tenant %s recovery holder %s claim: %v\noutput: %s", proto.name, tenantID, h.username, err, out)
		}
	}
	return holders
}

// recoverTenantBarrier submits each recovery holder's share to tenantID's
// recover quorum and requires the last submission to complete it.
func recoverTenantBarrier(t *testing.T, n *multiProtoNode, proto multiProtocol, tenantID string, holders []*officer) {
	t.Helper()
	var outcome transport.QuorumOutcome
	for _, h := range holders {
		out, err := runAsTenantOfficer(t, n, proto, h, "--output", "json", "tenant", "barrier", "recovery", "recover",
			"--tenant-id", tenantID, "--username", h.username, "--envelope", h.envelope, "--key", h.keyPath)
		if err != nil {
			t.Fatalf("[%s] tenant %s barrier recovery recover as %s: %v\noutput: %s", proto.name, tenantID, h.username, err, out)
		}
		decodeJSON(t, out, &outcome)
	}
	if !outcome.Complete {
		t.Fatalf("[%s] tenant %s recover quorum incomplete after every holder submitted: %+v", proto.name, tenantID, outcome)
	}
}

// assertBackupHasNoPlaintext checks that dir holds backup artifacts and that
// none of them carries plaintext in the clear.
func assertBackupHasNoPlaintext(t *testing.T, dir, plaintext string) {
	t.Helper()
	files := 0
	if err := filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files++
		}
		return err
	}); err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if files == 0 {
		t.Fatalf("backup dir %s holds no artifact to scan", dir)
	}
	assertBackupDirHasNoPlaintext(t, dir, plaintext)
}

// startStandaloneModeNodeWithCA starts a standalone node as
// startStandaloneModeNodeWithConfig does, but under the given CA, so two
// nodes trust the same client certificates.
func startStandaloneModeNodeWithCA(t *testing.T, ca *testCA, backend, extraYAML string, extraArgs ...string) *multiProtoNode {
	t.Helper()
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	dataDir := t.TempDir()
	cfgPath := writeStandaloneModeConfig(t, backend, extraYAML)

	sockDir, err := os.MkdirTemp("", "qrdb-sa-")
	if err != nil {
		t.Fatalf("startStandaloneModeNodeWithCA: socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")
	quicPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 3) // admin (REST), grpc, mcp
	restPort, grpcPort, mcpPort := tcpPorts[0], tcpPorts[1], tcpPorts[2]
	const passphrase = "standalone-mode-harness-passphrase"

	args := []string{
		"start",
		"--config", cfgPath,
		"--mode", "standalone",
		"--data-dir", dataDir,
		"--admin-port", fmt.Sprintf("%d", restPort),
		"--grpc-port", fmt.Sprintf("%d", grpcPort),
		"--auth-enabled",
		"--enable-rest",
		"--enable-grpc",
		"--enable-quic", "--quic-port", fmt.Sprintf("%d", quicPort),
		"--enable-mcp", "--mcp-port", fmt.Sprintf("%d", mcpPort),
		"--enable-unix", "--unix-socket-path", unixSocket,
	}
	args = append(args, extraArgs...)
	args = append(args, ca.tlsFlags(t)...)
	proc := startNode(t, bin, args, fmt.Sprintf("[standalone backend=%s] ", backend))

	waitForBarrierStatusReachable(t, ca, restPort, 90*time.Second)
	initAndUnsealBarrier(t, ca, restPort, passphrase)
	waitForAdmin(t, ca.Pool, restPort, 90*time.Second)
	clientCert, clientKey := ca.boundAdminCert(t, dataDir)

	n := &multiProtoNode{
		cli:        cli,
		ca:         ca,
		dataDir:    dataDir,
		clientCert: clientCert,
		clientKey:  clientKey,
		unixSocket: unixSocket,
		restPort:   restPort,
		grpcPort:   grpcPort,
		mcpPort:    mcpPort,
		quicPort:   quicPort,
		passphrase: passphrase,
		bin:        bin,
		startArgs:  args,
		proc:       proc,
	}
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n, proto, 60*time.Second)
	}
	return n
}
