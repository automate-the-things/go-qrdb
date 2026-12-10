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
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// objstoreReclaimNode is a standalone node whose configuration declares two
// objstore databases, each on its own local-provider root, served on every
// transport.
type objstoreReclaimNode struct {
	*multiProtoNode
	bin  string
	args []string
	proc *exec.Cmd
	out  *watchOutputBuf
}

// writeObjstoreReclaimConfig declares one objstore database per entry of
// roots, named by the key, on the local provider at the value. The seal is
// off: a node under the seal refuses a database with its own objstore block.
func writeObjstoreReclaimConfig(t *testing.T, roots map[string]string, names []string) string {
	t.Helper()
	var b strings.Builder
	b.WriteString("seal:\n  enabled: false\nauth:\n  enabled: false\ndatabases:\n")
	for _, name := range names {
		fmt.Fprintf(&b, "  - name: %q\n    backend: \"objstore\"\n    objstore:\n      provider: local\n      settings:\n        path: %q\n",
			name, roots[name])
	}
	path := filepath.Join(t.TempDir(), "qrdbd.yaml")
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func startObjstoreReclaimNode(t *testing.T, cfgPath string) *objstoreReclaimNode {
	t.Helper()
	bin := buildBinary(t)
	cli := buildCLIBinary(t)
	ca := generateTestCA(t)
	dataDir := t.TempDir()
	sockDir, err := os.MkdirTemp("", "qrdb-or-")
	if err != nil {
		t.Fatalf("socket dir: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(sockDir) })
	unixSocket := filepath.Join(sockDir, "qrdbd.sock")
	quicPort := allocatePorts(t, 1)[0]
	tcpPorts := allocateTCPPorts(t, 3)
	args := append([]string{
		"start",
		"--config", cfgPath,
		"--mode", "standalone",
		"--data-dir", dataDir,
		"--admin-port", strconv.Itoa(tcpPorts[0]),
		"--grpc-port", strconv.Itoa(tcpPorts[1]),
		"--enable-rest",
		"--enable-grpc",
		"--enable-quic", "--quic-port", strconv.Itoa(quicPort),
		"--enable-mcp", "--mcp-port", strconv.Itoa(tcpPorts[2]),
		"--enable-unix", "--unix-socket-path", unixSocket,
	}, ca.tlsFlags(t)...)
	clientCert, clientKey := ca.boundAdminCert(t, t.TempDir())
	n := &objstoreReclaimNode{
		multiProtoNode: &multiProtoNode{
			cli: cli, ca: ca, dataDir: dataDir,
			clientCert: clientCert, clientKey: clientKey,
			unixSocket: unixSocket,
			restPort:   tcpPorts[0], grpcPort: tcpPorts[1], mcpPort: tcpPorts[2], quicPort: quicPort,
		},
		bin:  bin,
		args: args,
		out:  &watchOutputBuf{},
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("node output:\n%s", n.out)
		}
	})
	n.start(t)
	return n
}

func (n *objstoreReclaimNode) start(t *testing.T) {
	t.Helper()
	n.proc = spawnNode(t, n.bin, n.args, n.out)
	waitForAdmin(t, n.ca.Pool, n.restPort, 90*time.Second)
	for _, proto := range multiProtocols {
		waitForCLIProtoReady(t, n.multiProtoNode, proto, 60*time.Second)
	}
}

func (n *objstoreReclaimNode) restart(t *testing.T) {
	t.Helper()
	stopNode(t, n.proc, 30*time.Second)
	n.start(t)
}

// objectFiles lists the regular files under root: the objects the local
// provider holds there.
func objectFiles(t *testing.T, root string) []string {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) && path == root {
				return filepath.SkipDir
			}
			return err
		}
		if d.Type().IsRegular() {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	return files
}

// TestObjstoreDropReclaim_Standalone: an objstore database declared by a
// databases: entry is written and read through the CLI on every transport,
// survives a restart, and its drop takes every object it held out of its
// bucket while the other objstore database reads back every key. The next
// start provisions the entry again, on the released namespace, and the
// re-created database is empty.
//
// The databases are the system tenant's, declared by the node's
// configuration: on main an isolated tenant's objstore create is refused
// (objstore_volume_isolation_cli_test.go), so no isolated tenant can hold
// one to drop.
func TestObjstoreDropReclaim_Standalone(t *testing.T) {
	buckets := t.TempDir()
	roots := map[string]string{
		"blobs":  filepath.Join(buckets, "blobs-bucket"),
		"keeper": filepath.Join(buckets, "keeper-bucket"),
	}
	names := []string{"blobs", "keeper"}
	node := startObjstoreReclaimNode(t, writeObjstoreReclaimConfig(t, roots, names))

	want := map[string]map[string]string{}
	for _, db := range names {
		want[db] = map[string]string{}
		for _, proto := range multiProtocols {
			key, value := "k-"+proto.name, db+"-value-"+proto.name
			if out, err := runCLIProto(t, node.multiProtoNode, proto, "--database", db, "kv", "put", key, value); err != nil {
				t.Fatalf("[%s] kv put %s/%s: %v\n%s", proto.name, db, key, err, out)
			}
			want[db][key] = value
		}
	}
	readBack := func(db, label string) {
		t.Helper()
		for _, proto := range multiProtocols {
			for key, value := range want[db] {
				out, err := runCLIProto(t, node.multiProtoNode, proto, "--database", db, "kv", "get", key)
				if err != nil {
					t.Fatalf("[%s] kv get %s/%s %s: %v\n%s", proto.name, db, key, label, err, out)
				}
				if got := strings.TrimSpace(out); got != value {
					t.Fatalf("[%s] kv get %s/%s %s = %q, want %q", proto.name, db, key, label, got, value)
				}
			}
		}
	}
	readBack("blobs", "after the writes")
	readBack("keeper", "after the writes")

	node.restart(t)
	readBack("blobs", "after a restart")
	readBack("keeper", "after a restart")
	if len(objectFiles(t, roots["blobs"])) == 0 {
		t.Fatalf("bucket %s holds no object before the drop", roots["blobs"])
	}

	rest := multiProtocols[0]
	if out, err := runCLIProto(t, node.multiProtoNode, rest, "database", "drop", "blobs"); err != nil {
		t.Fatalf("database drop blobs: %v\n%s", err, out)
	}
	if left := objectFiles(t, roots["blobs"]); len(left) != 0 {
		t.Fatalf("the drop left %d objects of blobs in its bucket: %v", len(left), left)
	}
	for _, proto := range multiProtocols {
		out, err := runCLIProto(t, node.multiProtoNode, proto, "database", "list")
		if err != nil {
			t.Fatalf("[%s] database list: %v\n%s", proto.name, err, out)
		}
		if strings.Contains(out, "blobs") {
			t.Fatalf("[%s] database list shows dropped blobs:\n%s", proto.name, out)
		}
	}
	readBack("keeper", "after the drop")

	// The entry is still declared, so the next start provisions it again on
	// the namespace the drop released.
	node.restart(t)
	readBack("keeper", "after the re-create")
	for _, proto := range multiProtocols {
		for key := range want["blobs"] {
			out, err := runCLIProto(t, node.multiProtoNode, proto, "--database", "blobs", "kv", "get", key)
			if err == nil {
				t.Fatalf("[%s] re-created blobs still holds %s = %q", proto.name, key, strings.TrimSpace(out))
			}
			if !strings.Contains(strings.ToLower(out), "not found") {
				t.Fatalf("[%s] kv get %s on the re-created blobs: want not found, got %v\n%s", proto.name, key, err, out)
			}
		}
	}
	for _, proto := range multiProtocols {
		key, value := "after-"+proto.name, "recreated-"+proto.name
		if out, err := runCLIProto(t, node.multiProtoNode, proto, "--database", "blobs", "kv", "put", key, value); err != nil {
			t.Fatalf("[%s] kv put on the re-created blobs: %v\n%s", proto.name, err, out)
		}
		out, err := runCLIProto(t, node.multiProtoNode, proto, "--database", "blobs", "kv", "get", key)
		if err != nil || strings.TrimSpace(out) != value {
			t.Fatalf("[%s] kv get on the re-created blobs = %q, %v; want %q", proto.name, strings.TrimSpace(out), err, value)
		}
	}
}
