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

//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// writeDEKKeyFile provisions one key file of the built-in "software" key-wrap
// provider inside dir, so --dek-key-dir resolves keyRef. The tenant DEK
// keyring's default key reference is the caller's tenant ID itself, "system"
// for every call these tests make (mTLS-authenticated, no tenant header). The
// key is derived from keyRef: two references never hold the same key.
func writeDEKKeyFile(t *testing.T, dir, keyRef string) {
	t.Helper()
	key := sha256.Sum256([]byte(keyRef))
	if err := os.WriteFile(filepath.Join(dir, keyRef), key[:], 0o600); err != nil {
		t.Fatalf("write DEK key file: %v", err)
	}
}

// The tenant DEK keyring end to end against real qrdbd processes: a keyring
// record written through one node is replicated through the system shard, so
// every node decrypts what any node encrypted, sees every rotation, and
// honours every retirement; and the versions survive a full restart.

// dekCall POSTs (or GETs, for status) a keyring request to a node and
// decodes the JSON reply into out. It retries transport errors and 5xx
// answers until the deadline, because a follower that has not yet applied
// the latest entry answers the moment the cluster settles; any 4xx is the
// node's final word and is returned as the status.
func dekCall(t *testing.T, ca *testCA, port int, method, path string, body, out any) int {
	t.Helper()
	client := mtlsHTTPClient(t, ca, 10*time.Second)
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			t.Fatalf("marshal: %v", err)
		}
	}
	url := fmt.Sprintf("https://127.0.0.1:%d%s", port, path)
	deadline := time.After(30 * time.Second)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var last string
	for {
		req, err := http.NewRequest(method, url, bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err == nil {
			data, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				t.Fatalf("read body: %v", readErr)
			}
			if resp.StatusCode < 500 {
				if resp.StatusCode == http.StatusOK && out != nil {
					if err := json.Unmarshal(data, out); err != nil {
						t.Fatalf("decode %s: %v (%s)", path, err, data)
					}
				}
				return resp.StatusCode
			}
			last = fmt.Sprintf("status %d: %s", resp.StatusCode, data)
		} else {
			last = err.Error()
		}
		select {
		case <-deadline:
			t.Fatalf("%s %s on port %d never answered: %s", method, path, port, last)
		case <-tick.C:
		}
	}
}

// mustDEK is dekCall that requires 200.
func mustDEK(t *testing.T, ca *testCA, port int, method, path string, body, out any) {
	t.Helper()
	if code := dekCall(t, ca, port, method, path, body, out); code != http.StatusOK {
		t.Fatalf("%s %s on port %d: status %d", method, path, port, code)
	}
}

// decryptsOn reports the plaintext a node returns for ciphertext.
func decryptsOn(t *testing.T, ca *testCA, port int, ciphertext, aad []byte) []byte {
	t.Helper()
	var dec transport.TenantDEKDecryptResponse
	mustDEK(t, ca, port, http.MethodPost, "/v1/dek/decrypt",
		transport.TenantDEKDecryptRequest{Ciphertext: ciphertext, AAD: aad}, &dec)
	return dec.Plaintext
}

func TestDEK_Cluster_EveryNodeDecryptsEveryVersion(t *testing.T) {
	dekKeyDir := t.TempDir()
	writeDEKKeyFile(t, dekKeyDir, "system")
	ports, _, ca := startThreeNodeCluster(t, "memory", "--dek-key-dir", dekKeyDir)
	aad := []byte("system/db/password")

	// Version 1 is created by the first encryption, on node 1.
	var v1 transport.TenantDEKEncryptResponse
	mustDEK(t, ca, ports[0], http.MethodPost, "/v1/dek/encrypt",
		transport.TenantDEKEncryptRequest{Plaintext: []byte("first"), AAD: aad}, &v1)
	if v1.Version != 1 {
		t.Fatalf("first encryption sealed under v%d, want v1", v1.Version)
	}

	// Rotate on node 2; node 3 encrypts under the new version.
	var st transport.TenantDEKStatusResponse
	mustDEK(t, ca, ports[1], http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{}, &st)
	if st.CurrentVersion != 2 {
		t.Fatalf("rotate on node 2: current v%d, want v2", st.CurrentVersion)
	}
	var v2 transport.TenantDEKEncryptResponse
	mustDEK(t, ca, ports[2], http.MethodPost, "/v1/dek/encrypt",
		transport.TenantDEKEncryptRequest{Plaintext: []byte("second"), AAD: aad}, &v2)
	if v2.Version != 2 {
		t.Fatalf("node 3 sealed under v%d after the rotation, want v2", v2.Version)
	}

	// Every node decrypts both versions.
	for i, port := range ports {
		if got := decryptsOn(t, ca, port, v1.Ciphertext, aad); !bytes.Equal(got, []byte("first")) {
			t.Errorf("node %d: v1 decrypts to %q", i+1, got)
		}
		if got := decryptsOn(t, ca, port, v2.Ciphertext, aad); !bytes.Equal(got, []byte("second")) {
			t.Errorf("node %d: v2 decrypts to %q", i+1, got)
		}
	}

	// Rewrap the v1 ciphertext on node 1; the result reads on node 3.
	var rw transport.TenantDEKRewrapResponse
	mustDEK(t, ca, ports[0], http.MethodPost, "/v1/dek/rewrap",
		transport.TenantDEKRewrapRequest{Ciphertext: v1.Ciphertext, AAD: aad}, &rw)
	if rw.FromVersion != 1 || rw.ToVersion != 2 {
		t.Fatalf("rewrap: v%d -> v%d, want v1 -> v2", rw.FromVersion, rw.ToVersion)
	}
	if got := decryptsOn(t, ca, ports[2], rw.Ciphertext, aad); !bytes.Equal(got, []byte("first")) {
		t.Errorf("node 3: rewrapped ciphertext decrypts to %q", got)
	}

	// A mismatched AAD fails on every node.
	for i, port := range ports {
		code := dekCall(t, ca, port, http.MethodPost, "/v1/dek/decrypt",
			transport.TenantDEKDecryptRequest{Ciphertext: v2.Ciphertext, AAD: []byte("other")}, nil)
		if code != http.StatusBadRequest {
			t.Errorf("node %d: mismatched AAD answered %d, want 400", i+1, code)
		}
	}

	// The current version cannot be retired; v1 can, on node 3, and from then
	// on no node decrypts it.
	if code := dekCall(t, ca, ports[0], http.MethodPost, "/v1/dek/retire",
		transport.TenantDEKRetireRequest{Version: 2}, nil); code != http.StatusConflict {
		t.Fatalf("retiring the current version answered %d, want 409", code)
	}
	mustDEK(t, ca, ports[2], http.MethodPost, "/v1/dek/retire", transport.TenantDEKRetireRequest{Version: 1}, &st)
	for i, port := range ports {
		code := dekCall(t, ca, port, http.MethodPost, "/v1/dek/decrypt",
			transport.TenantDEKDecryptRequest{Ciphertext: v1.Ciphertext, AAD: aad}, nil)
		if code != http.StatusConflict {
			t.Errorf("node %d: a retired version answered %d, want 409", i+1, code)
		}
	}

	// Naming another tenant is refused.
	if code := dekCall(t, ca, ports[1], http.MethodGet, "/v1/dek/status?tenant_id=someone-else", nil, nil); code != http.StatusForbidden {
		t.Errorf("cross-tenant status answered %d, want 403", code)
	}
}

// durableDEKNode is one qrdbd process on a durable data directory with the
// software key-wrap provider's key file in place.
type durableDEKNode struct {
	ca        *testCA
	bin       string
	args      []string
	adminPort int
	cmd       *exec.Cmd
}

// startDurableDEKNode boots the node for the first time.
func startDurableDEKNode(t *testing.T) *durableDEKNode {
	t.Helper()
	bin := buildBinary(t)
	ca := generateTestCA(t)
	ports := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()
	dekKeyDir := t.TempDir()
	writeDEKKeyFile(t, dekKeyDir, "system")
	certPath, keyPath := ca.generateNodeCert(t)
	n := &durableDEKNode{ca: ca, bin: bin, adminPort: adminPorts[0], args: []string{
		"start",
		"--listen", fmt.Sprintf("0.0.0.0:%d", ports[0]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[0]),
		"--data-dir", dataDir,
		"--sm", "pebble",
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", ports[0]),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
		"--tls-ca-file", ca.CertPath,
		"--tls-cert-file", certPath,
		"--tls-key-file", keyPath,
		"--dek-key-dir", dekKeyDir,
	}}
	n.start(t, "[dek-R1] ", bootstrapNodes)
	return n
}

// start runs the process and waits until it serves. boot is bootstrapNodes on
// the first start and waitForNodesSelfUnsealed on a restart: the none barrier
// the first boot initialized survives the restart and the node unseals it
// itself.
func (n *durableDEKNode) start(t *testing.T, prefix string, boot func(*testing.T, *testCA, ...int)) {
	t.Helper()
	n.cmd = startNode(t, n.bin, n.args, prefix)
	boot(t, n.ca, n.adminPort)
	waitForAdmin(t, n.ca.Pool, n.adminPort, 90*time.Second)
	waitForLeaderViaAdmin(t, n.ca, []int{n.adminPort}, 60*time.Second)
}

// restart stops the process and starts it again on the same data directory.
func (n *durableDEKNode) restart(t *testing.T) {
	t.Helper()
	if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	_ = awaitNodeExit(t, n.cmd, nodeStopTimeout)
	n.start(t, "[dek-R2] ", waitForNodesSelfUnsealed)
}

// TestDEK_VersionsSurviveARestart stops a durable single node after two
// versions exist and checks both still decrypt, and the keyring still reports
// both, once it is back.
func TestDEK_VersionsSurviveARestart(t *testing.T) {
	n := startDurableDEKNode(t)
	ca, port := n.ca, n.adminPort
	aad := []byte("restart")
	var v1, v2 transport.TenantDEKEncryptResponse
	mustDEK(t, ca, port, http.MethodPost, "/v1/dek/encrypt",
		transport.TenantDEKEncryptRequest{Plaintext: []byte("one"), AAD: aad}, &v1)
	mustDEK(t, ca, port, http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{}, nil)
	mustDEK(t, ca, port, http.MethodPost, "/v1/dek/encrypt",
		transport.TenantDEKEncryptRequest{Plaintext: []byte("two"), AAD: aad}, &v2)

	n.restart(t)
	if got := decryptsOn(t, ca, port, v1.Ciphertext, aad); !bytes.Equal(got, []byte("one")) {
		t.Errorf("v1 after restart decrypts to %q", got)
	}
	if got := decryptsOn(t, ca, port, v2.Ciphertext, aad); !bytes.Equal(got, []byte("two")) {
		t.Errorf("v2 after restart decrypts to %q", got)
	}
	var st transport.TenantDEKStatusResponse
	mustDEK(t, ca, port, http.MethodGet, "/v1/dek/status", nil, &st)
	if st.CurrentVersion != 2 || len(st.Versions) != 2 {
		t.Errorf("status after restart = %+v, want two versions with v2 current", st)
	}
}

// TestDEK_NamedKeysAndRewrapKeySurviveARestart replaces the wrapping of one of
// two named keys on a durable single node, restarts it, and checks that both
// keys still decrypt what they sealed before and are still listed. qrdbd has
// one key reference per tenant, so the replaced wrapping names the same key as
// before; TestDEK_ReplacedWrappingSurvivesARestart moves to a second one.
func TestDEK_NamedKeysAndRewrapKeySurviveARestart(t *testing.T) {
	n := startDurableDEKNode(t)
	ca, port := n.ca, n.adminPort
	aad := []byte("restart")
	names := []string{"billing", "payments"}
	sealed := map[string][]byte{}
	for _, name := range names {
		var key transport.TenantDEKKey
		mustDEK(t, ca, port, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: name}, &key)
		if key.Name != name || key.CurrentVersion != 1 {
			t.Fatalf("create %s = %+v", name, key)
		}
		var enc transport.TenantDEKEncryptResponse
		mustDEK(t, ca, port, http.MethodPost, "/v1/dek/encrypt",
			transport.TenantDEKEncryptRequest{KeyName: name, Plaintext: []byte("for " + name), AAD: aad}, &enc)
		sealed[name] = enc.Ciphertext
	}

	var st transport.TenantDEKStatusResponse
	mustDEK(t, ca, port, http.MethodPost, "/v1/dek/rewrap-key",
		transport.TenantDEKRewrapKeyRequest{KeyName: "billing", Version: 1}, &st)
	if st.KeyName != "billing" || st.CurrentVersion != 1 || len(st.Versions) != 1 {
		t.Fatalf("rewrap key = %+v, want billing's one version", st)
	}
	if code := dekCall(t, ca, port, http.MethodPost, "/v1/dek/rewrap-key",
		transport.TenantDEKRewrapKeyRequest{KeyName: "billing", Version: 9}, nil); code != http.StatusNotFound {
		t.Errorf("rewrap key of an unknown version answered %d, want 404", code)
	}

	n.restart(t)
	for _, name := range names {
		var dec transport.TenantDEKDecryptResponse
		mustDEK(t, ca, port, http.MethodPost, "/v1/dek/decrypt",
			transport.TenantDEKDecryptRequest{KeyName: name, Ciphertext: sealed[name], AAD: aad}, &dec)
		if string(dec.Plaintext) != "for "+name {
			t.Errorf("%s after restart decrypts to %q", name, dec.Plaintext)
		}
	}
	var list transport.TenantDEKListKeysResponse
	mustDEK(t, ca, port, http.MethodGet, "/v1/dek/keys", nil, &list)
	if len(list.Keys) != 2 || list.Keys[0].Name != "billing" || list.Keys[1].Name != "payments" {
		t.Errorf("list after restart = %+v, want billing and payments", list)
	}
}

// TestDEK_ReplacedWrappingSurvivesARestart moves a durable node to a second
// key-encryption key, replaces the wrapping of a named key and of the default
// keyring, takes the first key away and restarts the node. Each stored
// wrapping then names the second key and opens under it, which a replacement
// that was answered but not stored would not.
func TestDEK_ReplacedWrappingSurvivesARestart(t *testing.T) {
	const oldRef, newRef = "kek-old", "kek-new"
	keyDir := t.TempDir()
	writeDEKKeyFile(t, keyDir, oldRef)
	writeDEKKeyFile(t, keyDir, newRef)
	var keyRef atomic.Pointer[string]
	use := func(ref string) { keyRef.Store(&ref) }
	use(oldRef)

	cfg := homeNodeConfig(t)
	addr := fmt.Sprintf("127.0.0.1:%d", allocatePorts(t, 1)[0])
	cfg.Raft.ReplicaID = 1
	cfg.Raft.RaftAddress = addr
	cfg.Raft.ListenAddress = addr
	mode := homeNodeMode{name: "raft", open: func(ctx context.Context, cfg *qrdbconfig.Config) (*qrdbnode.Node, error) {
		return qrdbnode.NewClusteredNode(ctx, cfg, map[uint64]string{1: addr},
			[]server.ServerOption{server.WithDEKKeyDir(keyDir)},
			qrdbnode.WithDEKKeyRef(func(string) string { return *keyRef.Load() }))
	}}
	ctx, cancel := context.WithTimeout(tenant.WithTenantID(context.Background(), tenantid.System), 3*time.Minute)
	defer cancel()
	wantRef := func(when, name, want string, st *transport.TenantDEKStatusResponse, err error) {
		t.Helper()
		if err != nil || len(st.Versions) != 1 || st.Versions[0].KeyRef != want {
			t.Fatalf("%s: key %q = %+v, %v; want one version wrapped under %s", when, name, st, err, want)
		}
	}

	n := openHomeNode(t, mode, cfg)
	c := n.Client().DEK()
	if _, err := c.TenantDEKCreateKey(ctx, &transport.TenantDEKKeyRequest{KeyName: "billing"}); err != nil {
		t.Fatalf("create billing: %v", err)
	}
	names := []string{"billing", ""}
	sealed := map[string][]byte{}
	for _, name := range names {
		enc, err := c.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{KeyName: name, Plaintext: []byte("for " + name)})
		if err != nil {
			t.Fatalf("encrypt under %q: %v", name, err)
		}
		sealed[name] = enc.Ciphertext
		st, err := c.TenantDEKStatus(ctx, &transport.TenantDEKRequest{KeyName: name})
		wantRef("before the replacement", name, oldRef, st, err)
	}

	use(newRef)
	for _, name := range names {
		st, err := c.TenantDEKRewrapKey(ctx, &transport.TenantDEKRewrapKeyRequest{KeyName: name, Version: 1})
		wantRef("replacement", name, newRef, st, err)
	}
	if err := os.Remove(filepath.Join(keyDir, oldRef)); err != nil {
		t.Fatalf("remove the first key: %v", err)
	}

	if err := n.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c = openHomeNode(t, mode, cfg).Client().DEK()
	for _, name := range names {
		st, err := c.TenantDEKStatus(ctx, &transport.TenantDEKRequest{KeyName: name})
		wantRef("after the restart", name, newRef, st, err)
		dec, err := c.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{KeyName: name, Ciphertext: sealed[name]})
		if err != nil || string(dec.Plaintext) != "for "+name {
			t.Errorf("after the restart: decrypt under %q = %+v, %v", name, dec, err)
		}
	}
}
