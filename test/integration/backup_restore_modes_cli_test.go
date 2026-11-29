//go:build integration

package integration_test

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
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
	raft := startMultiProtocolNodeWithArgs(t, "mvcc", "--backup-dir", backupDir)
	raftKey := writeIntegrationKeyFile(t, raft.backupKeyDir, 0x21)
	raftSeed := seedEveryProto(t, raft, "raft-")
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
	sa := startStandaloneModeNodeWithConfig(t, "pebble", "",
		"--backup-dir", backupDir, "--backup-key-dir", raft.backupKeyDir)
	saSeed := seedEveryProto(t, sa, "standalone-")
	var saID string
	for _, proto := range multiProtocols {
		saID = backupCreateEncrypted(t, sa, proto, raftKey)

		out, err := runCLIProto(t, sa, proto, "--output", "json", "backup", "create",
			"--destination", "/backups/standalone-db-"+proto.name, "--database", "default",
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
	bootRestoreEmptied(t, sa, saID, false)
	assertSeedEveryProto(t, sa, saSeed)
	sa.stop(t)

	// --- raft: boot restore onto an emptied node, cross-mode refusal --------
	bootRestoreEmptied(t, raft, raftID, true)
	assertSeedEveryProto(t, raft, raftSeed)
	for _, proto := range multiProtocols {
		out, err := runCLIProto(t, raft, proto, "backup", "restore", "--id", saID)
		expectRefused(t, proto, "raft restore of a standalone backup", out, err, "cannot be restored on a node in mode")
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
// --restore-backup-id: a fresh barrier is initialized and unsealed, the
// restore runs before any listener, then every transport serves.
func bootRestoreEmptied(t *testing.T, n *multiProtoNode, backupID string, raft bool) {
	t.Helper()
	if err := os.RemoveAll(n.dataDir); err != nil {
		t.Fatalf("wipe data dir: %v", err)
	}
	args := append(append([]string{}, n.startArgs...), "--restore-backup-id", backupID)
	n.proc = startNode(t, n.bin, args, "[boot-restore "+backupID+"] ")
	waitForBarrierStatusReachable(t, n.ca, n.restPort, 90*time.Second)
	n.clientCert, n.clientKey = initAndUnsealBarrier(t, n.ca, n.restPort, n.passphrase)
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
