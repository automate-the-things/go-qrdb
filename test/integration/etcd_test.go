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
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// ---------------------------------------------------------------------------
// Build binary with etcd support
// ---------------------------------------------------------------------------

// buildBinaryWithEtcd compiles the qrdbd daemon binary with the qrdb_etcd
// build tag included. The harness caches builds per tag set, so this binary
// and the one buildBinary produces are compiled once each and never conflict.
func buildBinaryWithEtcd(t *testing.T) string {
	t.Helper()
	binary, err := qrdbdharness.BuildBinary(qrdbdharness.DaemonPackage,
		qrdbdharness.WithBuildTags(qrdbdharness.DefaultBuildTags+" qrdb_etcd"))
	if err != nil {
		t.Fatalf("buildBinaryWithEtcd: %v", err)
	}
	return binary
}

// ---------------------------------------------------------------------------
// Start node with etcd protocol
// ---------------------------------------------------------------------------

// startSingleNodeWithEtcd starts a single-node QRDB instance, creates a
// database with the etcd wire protocol enabled, and returns the admin port,
// the etcd gRPC port, and the test CA used for TLS. extraArgs are appended to
// the qrdbd start flags.
func startSingleNodeWithEtcd(t *testing.T, extraArgs ...string) (adminPort, etcdPort int, ca *testCA) {
	t.Helper()
	adminPort, etcdPort, _, ca = startSingleNodeWithEtcdGRPC(t, extraArgs...)
	return adminPort, etcdPort, ca
}

// startSingleNodeWithEtcdGRPC is startSingleNodeWithEtcd that also returns
// the node's qrdb gRPC port, for a test that drives the qrdb CLI against the
// same node.
func startSingleNodeWithEtcdGRPC(t *testing.T, extraArgs ...string) (adminPort, etcdPort, grpcPort int, ca *testCA) {
	t.Helper()

	bin := buildBinaryWithEtcd(t)
	ca = generateTestCA(t)
	raftPorts := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	etcdPorts := allocateTCPPorts(t, 1)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[0]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[0]),
		"--data-dir", dataDir,
		"--sm", "mvcc",
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPorts[0]),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, extraArgs...)
	args = append(args, ca.tlsFlags(t)...)

	startNode(t, bin, args, "[etcd-node] ")
	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{adminPorts[0]}, 60*time.Second)
	warmupWrite(t, ca, adminPorts[0], 15*time.Second)

	// Create a database with etcd protocol enabled via REST API.
	createDatabaseWithEtcd(t, ca, adminPorts[0], "etcd-test", etcdPorts[0])

	// Wait for the etcd gRPC server to become ready.
	waitForEtcdReady(t, ca, etcdPorts[0], 30*time.Second)

	return adminPorts[0], etcdPorts[0], grpcPorts[0], ca
}

// createDatabaseWithEtcd creates a raft-backend database via the REST API and
// then enables the etcd protocol on it via the PATCH endpoint. etcd's revision
// counter needs a replicated log, so only a raft-backend database may enable it.
func createDatabaseWithEtcd(t *testing.T, ca *testCA, adminPort int, dbName string, etcdPort int) {
	t.Helper()

	client := mtlsHTTPClient(t, ca, 10*time.Second)
	baseURL := fmt.Sprintf("https://127.0.0.1:%d", adminPort)
	if err := createDatabaseWithEtcdVia(client, baseURL, dbName, etcdPort, 90*time.Second, 250*time.Millisecond); err != nil {
		t.Fatalf("createDatabaseWithEtcd: %v", err)
	}
}

// createDatabaseWithEtcdVia is createDatabaseWithEtcd against any admin
// endpoint at baseURL: it creates a raft-backend database and enables the
// etcd protocol on it, retrying the create every interval for up to wait
// while it is refused as not active yet. It returns the first error rather
// than failing a test, so a test can drive it against a scripted server.
func createDatabaseWithEtcdVia(client *http.Client, baseURL, dbName string, etcdPort int, wait, interval time.Duration) error {
	// Step 1: Create the database.
	createBody := map[string]interface{}{
		"name":    dbName,
		"backend": "raft",
	}
	createJSON, err := json.Marshal(createBody)
	if err != nil {
		return fmt.Errorf("marshal create: %w", err)
	}

	createURL := baseURL + "/v1/databases"
	// A raft database claims a cluster-wide shard ID, which needs the cluster
	// feature cluster-shard-ids. It activates only once every member has
	// acknowledged it, learned on the next refresh: right after the cluster
	// turns healthy the create can be refused as not active yet (503),
	// before any side effect. Only that refusal is retried, as
	// cluster_enable_encryption_test.go does; any other answer is the
	// test's verdict.
	var (
		body    []byte
		status  int
		postErr error
	)
	pollUntil(wait, interval, func() bool {
		resp, err := client.Post(createURL, "application/json", bytes.NewReader(createJSON))
		if err != nil {
			postErr = err
			return true
		}
		body, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		status = resp.StatusCode
		return status != http.StatusServiceUnavailable || !strings.Contains(string(body), "is not active yet")
	})
	if postErr != nil {
		return fmt.Errorf("POST: %w", postErr)
	}
	if status != http.StatusCreated {
		return fmt.Errorf("POST status %d, body: %s", status, body)
	}

	// Step 2: Enable etcd protocol via PATCH.
	etcdBody := map[string]interface{}{
		"enabled":    true,
		"listenAddr": fmt.Sprintf("127.0.0.1:%d", etcdPort),
	}
	etcdJSON, err := json.Marshal(etcdBody)
	if err != nil {
		return fmt.Errorf("marshal etcd: %w", err)
	}

	etcdURL := fmt.Sprintf("%s/v1/databases/%s/etcd", baseURL, dbName)
	req, err := http.NewRequest(http.MethodPatch, etcdURL, bytes.NewReader(etcdJSON))
	if err != nil {
		return fmt.Errorf("new PATCH request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("PATCH: %w", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("PATCH status %d, body: %s", resp.StatusCode, body)
	}
	return nil
}

// scriptedAdmin is an admin endpoint that answers each POST /v1/databases
// with the next of its scripted replies and every PATCH with 200, and
// records the method and path of every request in order.
type scriptedAdmin struct {
	mu    sync.Mutex
	posts []scriptedReply
	calls []string
}

type scriptedReply struct {
	status int
	body   string
}

func (a *scriptedAdmin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls = append(a.calls, r.Method+" "+r.URL.Path)
	if r.Method == http.MethodPost && r.URL.Path == "/v1/databases" {
		reply := scriptedReply{status: http.StatusInternalServerError, body: "unscripted POST"}
		if len(a.posts) > 0 {
			reply, a.posts = a.posts[0], a.posts[1:]
		}
		w.WriteHeader(reply.status)
		_, _ = io.WriteString(w, reply.body)
		return
	}
	if r.Method == http.MethodPatch {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{}")
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

func (a *scriptedAdmin) recorded() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.calls...)
}

// TestEtcd_CreateDatabaseRetriesNotActiveYet proves the create retry without
// a cluster: the activation refusal (503 "is not active yet") is retried, so
// a 503 then a 201 is exactly two POSTs and then the PATCH; any other 503
// ends the attempt after one POST, with no PATCH.
func TestEtcd_CreateDatabaseRetriesNotActiveYet(t *testing.T) {
	const notActive = `{"error":"cluster feature cluster-shard-ids is not active yet"}`
	cases := []struct {
		name    string
		posts   []scriptedReply
		wantErr bool
		want    []string
	}{
		{
			name: "activation 503 then 201",
			posts: []scriptedReply{
				{status: http.StatusServiceUnavailable, body: notActive},
				{status: http.StatusCreated, body: `{"name":"etcd-test"}`},
			},
			want: []string{
				"POST /v1/databases",
				"POST /v1/databases",
				"PATCH /v1/databases/etcd-test/etcd",
			},
		},
		{
			name: "unrelated 503",
			posts: []scriptedReply{
				{status: http.StatusServiceUnavailable, body: `{"error":"no leader"}`},
				{status: http.StatusCreated, body: `{"name":"etcd-test"}`},
			},
			wantErr: true,
			want:    []string{"POST /v1/databases"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			admin := &scriptedAdmin{posts: tc.posts}
			srv := httptest.NewServer(admin)
			defer srv.Close()

			err := createDatabaseWithEtcdVia(srv.Client(), srv.URL, "etcd-test", 2379, 5*time.Second, 10*time.Millisecond)
			if tc.wantErr && err == nil {
				t.Fatal("createDatabaseWithEtcdVia: got nil error, want the unrelated 503 reported")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("createDatabaseWithEtcdVia: %v", err)
			}
			if got := admin.recorded(); !slices.Equal(got, tc.want) {
				t.Fatalf("requests = %q, want %q", got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// etcd client helpers
// ---------------------------------------------------------------------------

// waitForEtcdReady polls the etcd gRPC server until it accepts a connection
// or the timeout expires.
func waitForEtcdReady(t *testing.T, ca *testCA, port int, timeout time.Duration) {
	t.Helper()

	tlsCfg := etcdClientTLS(t, ca)

	if pollUntil(timeout, 200*time.Millisecond, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{fmt.Sprintf("https://127.0.0.1:%d", port)},
			DialTimeout: 2 * time.Second,
			TLS:         tlsCfg,
			DialOptions: []grpc.DialOption{
				grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
			},
		})
		if err != nil {
			cancel()
			return false
		}

		_, err = cli.Status(ctx, fmt.Sprintf("https://127.0.0.1:%d", port))
		cancel()
		cli.Close()
		return err == nil
	}) {
		return
	}

	t.Fatalf("waitForEtcdReady: timed out after %v waiting for etcd on port %d", timeout, port)
}

// etcdClientTLS returns the TLS configuration an etcd client presents: the
// admin client certificate. The etcd listener authenticates every RPC with
// the node's authenticator chain and refuses a client that presents none.
func etcdClientTLS(t *testing.T, ca *testCA) *tls.Config {
	t.Helper()
	_ = mtlsHTTPClient(t, ca, time.Second) // mints ca.adminCert once
	return &tls.Config{
		RootCAs:      ca.Pool,
		Certificates: []tls.Certificate{ca.adminCert},
		MinVersion:   tls.VersionTLS13,
	}
}

// newEtcdClient creates an etcd v3 client configured with TLS for the
// given port and test CA. The client is registered for cleanup via t.Cleanup.
func newEtcdClient(t *testing.T, ca *testCA, port int) *clientv3.Client {
	t.Helper()

	tlsCfg := etcdClientTLS(t, ca)

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{fmt.Sprintf("https://127.0.0.1:%d", port)},
		DialTimeout: 5 * time.Second,
		TLS:         tlsCfg,
		DialOptions: []grpc.DialOption{
			grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		},
	})
	if err != nil {
		t.Fatalf("newEtcdClient: %v", err)
	}
	t.Cleanup(func() { cli.Close() })

	return cli
}

// ---------------------------------------------------------------------------
// etcd integration tests
// ---------------------------------------------------------------------------

func TestEtcd_PutAndGet(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Put a key-value pair.
	_, err := cli.Put(ctx, "/test/greeting", "hello world")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Get it back and verify.
	resp, err := cli.Get(ctx, "/test/greeting")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("Get: expected 1 kv, got %d", len(resp.Kvs))
	}
	if string(resp.Kvs[0].Key) != "/test/greeting" {
		t.Errorf("key: got %q, want %q", string(resp.Kvs[0].Key), "/test/greeting")
	}
	if string(resp.Kvs[0].Value) != "hello world" {
		t.Errorf("value: got %q, want %q", string(resp.Kvs[0].Value), "hello world")
	}
}

func TestEtcd_DeleteRange(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Put 3 keys.
	keys := []string{"/del/alpha", "/del/bravo", "/del/charlie"}
	for _, k := range keys {
		if _, err := cli.Put(ctx, k, "value-"+k); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	// Delete one key.
	delResp, err := cli.Delete(ctx, "/del/bravo")
	if err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if delResp.Deleted != 1 {
		t.Errorf("Delete count: got %d, want 1", delResp.Deleted)
	}

	// Verify deleted key is gone.
	getResp, err := cli.Get(ctx, "/del/bravo")
	if err != nil {
		t.Fatalf("Get deleted key: %v", err)
	}
	if len(getResp.Kvs) != 0 {
		t.Errorf("deleted key should be gone, got %d kvs", len(getResp.Kvs))
	}

	// Verify remaining keys exist.
	for _, k := range []string{"/del/alpha", "/del/charlie"} {
		getResp, err := cli.Get(ctx, k)
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if len(getResp.Kvs) != 1 {
			t.Errorf("Get %s: expected 1 kv, got %d", k, len(getResp.Kvs))
		}
	}
}

// TestEtcd_RangeBounds: through the listener a key and range_end address the
// same keys in Range, in DeleteRange and in the compares and operations of a
// Txn: the all-keys range (key and range_end one 0x00 byte) includes a key
// beginning with 0x00 the listener accepted and the longest key of 0xff bytes
// a client can write; a range_end of one 0x00 byte is every key from the key
// on. A DeleteRange spanning the SQLite key space of a real SQLite database
// deletes the keys on both sides of it and leaves the SQLite database
// readable; one wholly inside it is refused.
func TestEtcd_RangeBounds(t *testing.T) {
	_, etcdPort, grpcPort, ca := startSingleNodeWithEtcdGRPC(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	zeroKey := "\x00zero"
	// The longest key of 0xff bytes a client of this database can write:
	// the listener stores a key under the database's namespace, which takes
	// its share of protocol.MaxClientKeyLength.
	namespacePrefix := tenant.ComposeNamespace(adminTenant, "etcd-test")
	longest := strings.Repeat("\xff", protocol.MaxClientKeyLength-len(namespacePrefix))
	tooLong := longest + "\xff"
	_, err := cli.Put(ctx, tooLong, "v")
	if err == nil {
		t.Fatalf("Put of a key of %d bytes succeeded; the longest is %d", len(tooLong), len(longest))
	}
	keyLimit := (&protocol.KeyTooLongError{Length: len(namespacePrefix) + len(tooLong)}).Error()
	if !strings.Contains(status.Convert(err).Message(), keyLimit) {
		t.Fatalf("Put of a key of %d bytes = %v, want the key length error %q", len(tooLong), err, keyLimit)
	}
	// "s" sorts before the SQLite key space [sqlite/, sqlite0) and "sz"
	// after it.
	keys := []string{"rb/a", "rb/b", "s", "sz", "z", "\xff\xff", longest}
	for _, k := range keys {
		if _, err := cli.Put(ctx, k, "v"); err != nil {
			t.Fatalf("Put key of %d bytes: %v", len(k), err)
		}
	}
	if _, err := cli.Put(ctx, zeroKey, "v"); err == nil {
		keys = append(keys, zeroKey)
	} else if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Put of a 0x00 key: %v", err)
	}
	slices.Sort(keys)

	// shortKeys names keys in a failure message, a long key by its first
	// bytes and its length.
	shortKeys := func(ks []string) []string {
		out := make([]string, 0, len(ks))
		for _, k := range ks {
			if len(k) > 8 {
				k = fmt.Sprintf("%s...(%d bytes)", k[:4], len(k))
			}
			out = append(out, k)
		}
		return out
	}
	keysOf := func(kvs []*mvccpb.KeyValue) []string {
		out := make([]string, 0, len(kvs))
		for _, kv := range kvs {
			out = append(out, string(kv.Key))
		}
		return out
	}
	// Each form: a key, the options of a Get and a Delete, the compare's
	// range end, and the keys of keys it addresses.
	forms := []struct {
		name string
		key  string
		opts []clientv3.OpOption
		end  string
		want []string
	}{
		{"range", "rb/a", []clientv3.OpOption{clientv3.WithRange("rb/c")}, "rb/c", []string{"rb/a", "rb/b"}},
		{"from key", "s", []clientv3.OpOption{clientv3.WithFromKey()}, "\x00", nil},
		{"all keys", "\x00", []clientv3.OpOption{clientv3.WithFromKey()}, "\x00", keys},
	}
	for _, k := range keys {
		if k >= "s" {
			forms[1].want = append(forms[1].want, k)
		}
	}
	for _, f := range forms {
		got, err := cli.Get(ctx, f.key, f.opts...)
		if err != nil {
			t.Fatalf("%s: Get: %v", f.name, err)
		}
		if !slices.Equal(keysOf(got.Kvs), f.want) || got.Count != int64(len(f.want)) {
			t.Fatalf("%s: Get = %d keys (count %d), want %d", f.name, len(got.Kvs), got.Count, len(f.want))
		}
		txn, err := cli.Txn(ctx).
			If(clientv3.Compare(clientv3.Version(f.key).WithRange(f.end), "=", 1)).
			Then(clientv3.OpGet(f.key, f.opts...)).
			Commit()
		if err != nil {
			t.Fatalf("%s: Txn: %v", f.name, err)
		}
		if !txn.Succeeded {
			t.Fatalf("%s: version compare over the range failed; every key is at version 1", f.name)
		}
		if read := txn.Responses[0].GetResponseRange(); !slices.Equal(keysOf(read.Kvs), f.want) {
			t.Fatalf("%s: Txn range = %q, want %q", f.name, shortKeys(keysOf(read.Kvs)), shortKeys(f.want))
		}
	}

	// A compare reaches the boundary keys: with only a boundary key moved to
	// version 2, a compare whose range includes it fails and one whose range
	// excludes it holds.
	compareHolds := func(key, end string, version int64) bool {
		t.Helper()
		txn, err := cli.Txn(ctx).If(clientv3.Compare(clientv3.Version(key).WithRange(end), "=", version)).Commit()
		if err != nil {
			t.Fatalf("Txn compare over [%q, %q): %v", shortKeys([]string{key}), shortKeys([]string{end}), err)
		}
		return txn.Succeeded
	}
	if _, err := cli.Put(ctx, longest, "v2"); err != nil {
		t.Fatalf("Put of the longest key: %v", err)
	}
	if compareHolds("\x00", "\x00", 1) || compareHolds("s", "\x00", 1) {
		t.Fatal("version = 1 over a range including the longest key at version 2 held")
	}
	if !compareHolds("\x00", longest, 1) {
		t.Fatal("version = 1 over the range below the longest key failed")
	}
	if slices.Contains(keys, zeroKey) {
		if _, err := cli.Put(ctx, zeroKey, "v2"); err != nil {
			t.Fatalf("Put of the 0x00 key: %v", err)
		}
		if !compareHolds("\x00", "\x01", 2) {
			t.Fatal("version = 2 over [0x00, 0x01) failed: the compare skipped the 0x00 key at version 2")
		}
		if !compareHolds("\x01", longest, 1) {
			t.Fatal("version = 1 over [0x01, longest) failed; it excludes both keys at version 2")
		}
	}

	// A real SQLite database, written through the VFS by the qrdb CLI into
	// this same database, puts its meta record and pages under sqlite/app/.
	cliBin := buildCLIBinary(t)
	certPath, keyPath := ca.boundAdminCert(t, t.TempDir())
	qrdb := func(args ...string) (string, error) {
		return runCLI(t, cliBin, append([]string{
			"--server", fmt.Sprintf("grpcs://127.0.0.1:%d", grpcPort),
			"--ca-file", ca.CertPath, "--cert-file", certPath, "--key-file", keyPath,
			"--timeout", "20s", "--database", "etcd-test",
		}, args...)...)
	}
	for _, stmt := range []string{"CREATE TABLE t (v TEXT)", "INSERT INTO t (v) VALUES ('kept')"} {
		if out, err := qrdb("sqlite", "exec", "app", stmt, "--concurrency", "optimistic"); err != nil {
			t.Fatalf("sqlite exec %q: %v\n%s", stmt, err, out)
		}
	}
	sqliteKeys := func() []string {
		t.Helper()
		got, err := cli.Get(ctx, "sqlite/app/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
		if err != nil {
			t.Fatalf("Get of the SQLite record: %v", err)
		}
		return keysOf(got.Kvs)
	}
	record := sqliteKeys()
	if !slices.Contains(record, "sqlite/app/meta") {
		t.Fatalf("SQLite record keys = %q, want sqlite/app/meta among them", record)
	}
	sqliteReadable := func(when string) {
		t.Helper()
		out, err := qrdb("--output", "json", "sqlite", "query", "app", "SELECT v FROM t")
		if err != nil || !strings.Contains(out, "kept") {
			t.Fatalf("%s: sqlite query = %v\n%s; want the row 'kept'", when, err, out)
		}
		if got := sqliteKeys(); !slices.Equal(got, record) {
			t.Fatalf("%s: SQLite record keys = %q, want %q", when, got, record)
		}
	}

	// A range wholly inside the SQLite key space is refused; one spanning it
	// deletes the keys on both sides of it, in one entry, and no SQLite key.
	if _, err := cli.Delete(ctx, "sqlite/app", clientv3.WithRange("sqlite/apq")); err == nil {
		t.Fatal("DeleteRange wholly inside the SQLite key space succeeded")
	}
	before, err := cli.Get(ctx, "rb/a")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	del, err := cli.Delete(ctx, "rb/a", clientv3.WithRange("t"), clientv3.WithPrevKV())
	if err != nil {
		t.Fatalf("DeleteRange spanning the SQLite key space: %v", err)
	}
	spanned := []string{"rb/a", "rb/b", "s", "sz"}
	if !slices.Equal(keysOf(del.PrevKvs), spanned) || del.Deleted != int64(len(spanned)) {
		t.Fatalf("DeleteRange = deleted %d %q, want %q", del.Deleted, keysOf(del.PrevKvs), spanned)
	}
	if del.Header.Revision != before.Header.Revision+1 {
		t.Fatalf("DeleteRange revision %d, want one entry at %d", del.Header.Revision, before.Header.Revision+1)
	}
	sqliteReadable("after the spanning delete")

	// The all-keys delete removes every key the all-keys Get read and,
	// again, no SQLite key.
	all, err := cli.Delete(ctx, "\x00", clientv3.WithFromKey())
	if err != nil {
		t.Fatalf("Delete all keys: %v", err)
	}
	if want := int64(len(keys) - len(spanned)); all.Deleted != want {
		t.Fatalf("Delete all keys = %d, want %d", all.Deleted, want)
	}
	left, err := cli.Get(ctx, "\x00", clientv3.WithFromKey(), clientv3.WithKeysOnly())
	if err != nil || !slices.Equal(keysOf(left.Kvs), record) {
		t.Fatalf("keys left after the all-keys delete = %q (err %v), want the SQLite record %q", keysOf(left.Kvs), err, record)
	}
	sqliteReadable("after the all-keys delete")
}

func TestEtcd_PrefixGet(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Put keys under different prefixes.
	kvs := map[string]string{
		"/app/config/a": "cfg-a",
		"/app/config/b": "cfg-b",
		"/app/data/c":   "data-c",
	}
	for k, v := range kvs {
		if _, err := cli.Put(ctx, k, v); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}

	// Get with prefix /app/config/.
	resp, err := cli.Get(ctx, "/app/config/", clientv3.WithPrefix())
	if err != nil {
		t.Fatalf("Get with prefix: %v", err)
	}
	if len(resp.Kvs) != 2 {
		t.Fatalf("prefix Get: expected 2 kvs, got %d", len(resp.Kvs))
	}

	// Verify only config keys are returned.
	gotKeys := make(map[string]bool, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		gotKeys[string(kv.Key)] = true
	}
	if !gotKeys["/app/config/a"] {
		t.Error("prefix Get: missing /app/config/a")
	}
	if !gotKeys["/app/config/b"] {
		t.Error("prefix Get: missing /app/config/b")
	}
	if gotKeys["/app/data/c"] {
		t.Error("prefix Get: unexpected /app/data/c in config prefix")
	}
}

func TestEtcd_Txn(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Put an initial value.
	_, err := cli.Put(ctx, "/txn/key", "initial")
	if err != nil {
		t.Fatalf("Put initial: %v", err)
	}

	// Execute Txn: If key value == "initial", then put new value.
	txnResp, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Value("/txn/key"), "=", "initial")).
		Then(clientv3.OpPut("/txn/key", "updated")).
		Else(clientv3.OpGet("/txn/key")).
		Commit()
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if !txnResp.Succeeded {
		t.Error("Txn: expected success, got failure")
	}

	// Verify the new value.
	getResp, err := cli.Get(ctx, "/txn/key")
	if err != nil {
		t.Fatalf("Get after Txn: %v", err)
	}
	if len(getResp.Kvs) != 1 {
		t.Fatalf("Get after Txn: expected 1 kv, got %d", len(getResp.Kvs))
	}
	if string(getResp.Kvs[0].Value) != "updated" {
		t.Errorf("value after Txn: got %q, want %q", string(getResp.Kvs[0].Value), "updated")
	}
}

// TestEtcd_TxnRequests drives row etcd-txn-requests with the upstream etcd
// client: the operations inside a Txn answer as etcd's do.
func TestEtcd_TxnRequests(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	mustTxn := func(name string, txn clientv3.Txn) *clientv3.TxnResponse {
		t.Helper()
		resp, err := txn.Commit()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return resp
	}
	getOne := func(key string) *clientv3.GetResponse {
		t.Helper()
		resp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get %s: %v", key, err)
		}
		return resp
	}

	// A value compare on an absent key fails whatever its result.
	for _, op := range []string{"=", "!=", "<", ">"} {
		resp := mustTxn("absent value "+op, cli.Txn(ctx).
			If(clientv3.Compare(clientv3.Value("/tr/absent"), op, "x")).
			Then(clientv3.OpPut("/tr/ran", "then")).
			Else(clientv3.OpPut("/tr/ran", "else")))
		if resp.Succeeded {
			t.Fatalf("value %s on an absent key succeeded", op)
		}
		if kvs := getOne("/tr/ran").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "else" {
			t.Fatalf("value %s on an absent key: ran = %+v, want else", op, kvs)
		}
	}

	// ignore_value and ignore_lease keep the key's value and lease.
	l1, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	l2, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := cli.Put(ctx, "/tr/keep", "v1", clientv3.WithLease(l1.ID)); err != nil {
		t.Fatalf("Put keep: %v", err)
	}
	mustTxn("ignore_value", cli.Txn(ctx).Then(
		clientv3.OpPut("/tr/keep", "", clientv3.WithIgnoreValue(), clientv3.WithLease(l2.ID))))
	if kvs := getOne("/tr/keep").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "v1" || kvs[0].Lease != int64(l2.ID) {
		t.Fatalf("after ignore_value: %+v, want v1 under lease %d", kvs, l2.ID)
	}
	mustTxn("ignore_lease", cli.Txn(ctx).Then(
		clientv3.OpPut("/tr/keep", "v2", clientv3.WithIgnoreLease())))
	if kvs := getOne("/tr/keep").Kvs; len(kvs) != 1 || string(kvs[0].Value) != "v2" || kvs[0].Lease != int64(l2.ID) {
		t.Fatalf("after ignore_lease: %+v, want v2 under lease %d", kvs, l2.ID)
	}

	// Keeping an absent key's value answers key-not-found and writes nothing.
	_, err = cli.Txn(ctx).Then(
		clientv3.OpPut("/tr/side", "x"),
		clientv3.OpPut("/tr/missing", "", clientv3.WithIgnoreValue())).Commit()
	if !errors.Is(err, rpctypes.ErrKeyNotFound) {
		t.Fatalf("ignore_value on an absent key: err = %v, want %v", err, rpctypes.ErrKeyNotFound)
	}
	if kvs := getOne("/tr/side").Kvs; len(kvs) != 0 {
		t.Fatalf("ignore_value on an absent key wrote side = %+v", kvs)
	}

	// A branch that puts one key twice, or puts a key its delete covers,
	// nested transactions included, is refused and writes nothing.
	dups := map[string][]clientv3.Op{
		"put twice": {clientv3.OpPut("/tr/dup", "1"), clientv3.OpPut("/tr/dup", "2")},
		"put under a ranged delete": {
			clientv3.OpDelete("/tr/", clientv3.WithPrefix()), clientv3.OpPut("/tr/dup", "1"),
		},
		"nested put of an outer put": {
			clientv3.OpPut("/tr/dup", "1"),
			clientv3.OpTxn(nil, []clientv3.Op{clientv3.OpPut("/tr/dup", "2")}, nil),
		},
	}
	for name, ops := range dups {
		_, err := cli.Txn(ctx).Then(ops...).Commit()
		if !errors.Is(err, rpctypes.ErrDuplicateKey) {
			t.Fatalf("%s: err = %v, want %v", name, err, rpctypes.ErrDuplicateKey)
		}
		if kvs := getOne("/tr/dup").Kvs; len(kvs) != 0 {
			t.Fatalf("%s wrote dup = %+v", name, kvs)
		}
	}

	// A range inside a Txn applies the sort and the bounds before the limit.
	if _, err := cli.Put(ctx, "/rs/c", "3"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	pa, err := cli.Put(ctx, "/rs/a", "2")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	pb2, err := cli.Put(ctx, "/rs/b", "1")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := cli.Put(ctx, "/rs/a", "4"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	ra, rb := pa.Header.Revision, pb2.Header.Revision
	ranges := []struct {
		name string
		opts []clientv3.OpOption
		want string
		more bool
	}{
		{"key descend", []clientv3.OpOption{clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend)}, "cba", false},
		{"create ascend limit 2", []clientv3.OpOption{clientv3.WithSort(clientv3.SortByCreateRevision, clientv3.SortAscend), clientv3.WithLimit(2)}, "ca", true},
		{"mod descend limit 1", []clientv3.OpOption{clientv3.WithSort(clientv3.SortByModRevision, clientv3.SortDescend), clientv3.WithLimit(1)}, "a", true},
		{"value keys only", []clientv3.OpOption{clientv3.WithSort(clientv3.SortByValue, clientv3.SortAscend), clientv3.WithKeysOnly()}, "bca", false},
		{"min mod before limit", []clientv3.OpOption{clientv3.WithMinModRev(rb), clientv3.WithLimit(1)}, "a", true},
		{"max create", []clientv3.OpOption{clientv3.WithMaxCreateRev(ra)}, "ac", false},
		{"min create", []clientv3.OpOption{clientv3.WithMinCreateRev(ra)}, "ab", false},
		{"max mod", []clientv3.OpOption{clientv3.WithMaxModRev(rb)}, "bc", false},
	}
	for _, r := range ranges {
		resp := mustTxn(r.name, cli.Txn(ctx).Then(clientv3.OpGet("/rs/", append([]clientv3.OpOption{clientv3.WithPrefix()}, r.opts...)...)))
		rr := resp.Responses[0].GetResponseRange()
		var got string
		for _, kv := range rr.Kvs {
			got += string(kv.Key[len("/rs/"):])
		}
		if got != r.want || rr.More != r.more || rr.Count != 3 {
			t.Fatalf("%s: keys %q more %v count %d, want %q more %v count 3", r.name, got, rr.More, rr.Count, r.want, r.more)
		}
	}
	resp := mustTxn("count only", cli.Txn(ctx).Then(clientv3.OpGet("/rs/", clientv3.WithPrefix(), clientv3.WithCountOnly())))
	if rr := resp.Responses[0].GetResponseRange(); len(rr.Kvs) != 0 || rr.Count != 3 {
		t.Fatalf("count only = %d kvs count %d, want 0 and 3", len(rr.Kvs), rr.Count)
	}

	// A sorted page is answered though its whole range is past the reply
	// limit, and a nested put keeps a value.
	big := strings.Repeat("x", 900<<10)
	for i := range 6 {
		if _, err := cli.Put(ctx, fmt.Sprintf("/rb/%d", i), big); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	resp = mustTxn("sorted page of a large range", cli.Txn(ctx).Then(
		clientv3.OpTxn(nil, []clientv3.Op{clientv3.OpPut("/rb/2", "", clientv3.WithIgnoreValue())}, nil),
		clientv3.OpGet("/rb/", clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByModRevision, clientv3.SortDescend), clientv3.WithLimit(1))))
	rr := resp.Responses[1].GetResponseRange()
	if len(rr.Kvs) != 1 || string(rr.Kvs[0].Key) != "/rb/2" || string(rr.Kvs[0].Value) != big || !rr.More || rr.Count != 6 {
		t.Fatalf("sorted page = %d kvs count %d more %v, want the kept /rb/2, 6 and more", len(rr.Kvs), rr.Count, rr.More)
	}
}

// TestEtcd_TxnCreateIfAbsentAndRace drives the etcd Txn a clientv3 caller
// relies on for leader election and optimistic writes: a put guarded by
// ModRevision == 0 creates the key once and answers the holder's value after;
// two clients racing one revision with the same guarded put see exactly one
// win (docs/SPEC.md: one revision, one winner); and a from-key read in a Txn
// honours limit and keys_only.
func TestEtcd_TxnCreateIfAbsentAndRace(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	other := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("create if absent", func(t *testing.T) {
		create := func(c *clientv3.Client, value string) *clientv3.TxnResponse {
			t.Helper()
			resp, err := c.Txn(ctx).
				If(clientv3.Compare(clientv3.ModRevision("/elect/leader"), "=", 0)).
				Then(clientv3.OpPut("/elect/leader", value)).
				Else(clientv3.OpGet("/elect/leader")).
				Commit()
			if err != nil {
				t.Fatalf("create-if-absent Txn: %v", err)
			}
			return resp
		}
		if first := create(cli, "one"); !first.Succeeded {
			t.Fatal("create-if-absent on an absent key failed its compare")
		}
		second := create(other, "two")
		if second.Succeeded {
			t.Fatal("create-if-absent on a present key succeeded")
		}
		kvs := second.Responses[0].GetResponseRange().Kvs
		if len(kvs) != 1 || string(kvs[0].Value) != "one" {
			t.Fatalf("the losing create read %v, want the holder's value one", kvs)
		}
	})

	t.Run("two clients race one revision", func(t *testing.T) {
		for round := 0; round < 10; round++ {
			put, err := cli.Put(ctx, "/race/key", fmt.Sprintf("base-%d", round))
			if err != nil {
				t.Fatalf("round %d put: %v", round, err)
			}
			rev := put.Header.Revision
			var (
				wg    sync.WaitGroup
				start = make(chan struct{})
				won   = make([]bool, 2)
				errs  = make([]error, 2)
			)
			for i, c := range []*clientv3.Client{cli, other} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					resp, err := c.Txn(ctx).
						If(clientv3.Compare(clientv3.ModRevision("/race/key"), "=", rev)).
						Then(clientv3.OpPut("/race/key", fmt.Sprintf("client-%d", i))).
						Commit()
					if err != nil {
						errs[i] = err
						return
					}
					won[i] = resp.Succeeded
				}()
			}
			close(start)
			wg.Wait()
			if err := errors.Join(errs...); err != nil {
				t.Fatalf("round %d Txn: %v", round, err)
			}
			if won[0] == won[1] {
				t.Fatalf("round %d: winners %v, want exactly one", round, won)
			}
			winner := 0
			if won[1] {
				winner = 1
			}
			got, err := cli.Get(ctx, "/race/key")
			if err != nil {
				t.Fatalf("round %d get: %v", round, err)
			}
			// The key's version counts its writes: one put and one winner a
			// round. Its revision is only known to be later than rev, since
			// the node writes its own records to the same store meanwhile.
			version := int64(2 * (round + 1))
			if len(got.Kvs) != 1 || string(got.Kvs[0].Value) != fmt.Sprintf("client-%d", winner) ||
				got.Kvs[0].Version != version || got.Kvs[0].ModRevision <= rev {
				t.Fatalf("round %d: key = %v, want client-%d at version %d and a revision after %d", round, got.Kvs, winner, version, rev)
			}
		}
	})

	t.Run("from-key read with limit and keys only", func(t *testing.T) {
		for _, k := range []string{"/from/b", "/from/a", "/from/c"} {
			if _, err := cli.Put(ctx, k, "v"); err != nil {
				t.Fatalf("put %s: %v", k, err)
			}
		}
		resp, err := cli.Txn(ctx).Then(
			clientv3.OpGet("/from/", clientv3.WithFromKey(), clientv3.WithLimit(1), clientv3.WithKeysOnly()),
			clientv3.OpGet("/from/", clientv3.WithPrefix(), clientv3.WithCountOnly()),
		).Commit()
		if err != nil {
			t.Fatalf("from-key Txn: %v", err)
		}
		r := resp.Responses[0].GetResponseRange()
		if len(r.Kvs) != 1 || string(r.Kvs[0].Key) != "/from/a" || len(r.Kvs[0].Value) != 0 || !r.More || r.Count < 3 {
			t.Fatalf("from-key limit 1 keys only = %v count %d more %v, want /from/a without its value", r.Kvs, r.Count, r.More)
		}
		if c := resp.Responses[1].GetResponseRange(); len(c.Kvs) != 0 || c.Count != 3 {
			t.Fatalf("prefix count only = %d kvs count %d, want none and 3", len(c.Kvs), c.Count)
		}
	})
}

func TestEtcd_Compact(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Generate several revisions by putting and deleting keys.
	for i := range 5 {
		key := fmt.Sprintf("/compact/key-%d", i)
		if _, err := cli.Put(ctx, key, fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}
	for i := range 3 {
		key := fmt.Sprintf("/compact/key-%d", i)
		if _, err := cli.Delete(ctx, key); err != nil {
			t.Fatalf("Delete %s: %v", key, err)
		}
	}

	// Get the current revision.
	statusResp, err := cli.Status(ctx, fmt.Sprintf("https://127.0.0.1:%d", etcdPort))
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	// Compact to the current revision.
	_, err = cli.Compact(ctx, statusResp.Header.Revision)
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

func TestEtcd_LeaseGrantAndRevoke(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Grant a lease with 60s TTL.
	leaseResp, err := cli.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	leaseID := leaseResp.ID
	if leaseID == 0 {
		t.Fatal("Grant: lease ID is 0")
	}

	// Put a key with the lease.
	_, err = cli.Put(ctx, "/lease/key", "leased-value", clientv3.WithLease(leaseID))
	if err != nil {
		t.Fatalf("Put with lease: %v", err)
	}

	// Verify TTL via TimeToLive.
	ttlResp, err := cli.TimeToLive(ctx, leaseID)
	if err != nil {
		t.Fatalf("TimeToLive: %v", err)
	}
	if ttlResp.TTL <= 0 {
		t.Errorf("TTL: got %d, want > 0", ttlResp.TTL)
	}

	// Revoke the lease.
	_, err = cli.Revoke(ctx, leaseID)
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	// Verify key is gone after lease revocation.
	getResp, err := cli.Get(ctx, "/lease/key")
	if err != nil {
		t.Fatalf("Get after Revoke: %v", err)
	}
	if len(getResp.Kvs) != 0 {
		t.Errorf("key should be gone after lease revoke, got %d kvs", len(getResp.Kvs))
	}
}

// TestEtcd_LeaseKeepAliveAndExpiry drives renewal and expiry through a stock
// etcd client: KeepAliveOnce keeps a short lease, and the key bound to it,
// alive well past its granted TTL, reporting the full TTL each time; once
// keep-alives stop the sweeper revokes the lease and deletes the key, and a
// keep-alive on the gone lease is answered with TTL 0, which the client
// reports as ErrLeaseNotFound.
func TestEtcd_LeaseKeepAliveAndExpiry(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const ttl = 3
	const key = "/lease/renewed"
	window := newRenewalWindow(ttl)
	sent := time.Now()
	leaseResp, err := cli.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	window.renewed(sent)
	if _, err = cli.Put(ctx, key, "v", clientv3.WithLease(leaseResp.ID)); err != nil {
		t.Fatalf("Put with lease: %v", err)
	}

	// Renew every second for twice the granted TTL. Each keep-alive either
	// renews the lease, and its key is there, or answers lease-not-found, and
	// its key is gone; never a renewal followed by a missing key. Only the
	// window a renewal guarantees is judged, so a host too loaded to renew
	// within the TTL lets the lease expire rather than failing the test.
	renewEvery := time.NewTicker(time.Second)
	defer renewEvery.Stop()
	renewUntil := time.After(2 * ttl * time.Second)
renewing:
	for {
		sent = time.Now()
		ka, kaErr := cli.KeepAliveOnce(ctx, leaseResp.ID)
		if errors.Is(kaErr, rpctypes.ErrLeaseNotFound) {
			if window.guaranteed() {
				t.Fatalf("KeepAliveOnce answered lease-not-found before %v, the deadline the last renewal guaranteed", window.until)
			}
			getResp, getErr := cli.Get(ctx, key)
			if getErr != nil || len(getResp.Kvs) != 0 {
				t.Fatalf("Get after KeepAliveOnce answered lease-not-found = %v, err=%v; want the key gone", getResp, getErr)
			}
			t.Logf("the host renewed too slowly to keep the %ds lease: it expired and took its key", ttl)
			break renewing
		}
		if kaErr != nil {
			t.Fatalf("KeepAliveOnce: %v", kaErr)
		}
		if ka.ID != leaseResp.ID || ka.TTL != ttl {
			t.Fatalf("KeepAliveOnce = {ID: %d, TTL: %d}, want {ID: %d, TTL: %d}", ka.ID, ka.TTL, leaseResp.ID, ttl)
		}
		window.renewed(sent)
		getResp, err := cli.Get(ctx, key)
		if err != nil {
			t.Fatalf("Get after a renewal: %v", err)
		}
		if len(getResp.Kvs) != 1 {
			if window.guaranteed() {
				t.Fatalf("Get before %v, the deadline a successful renewal guaranteed, = %v; want the key", window.until, getResp)
			}
			t.Logf("Get after a renewal answered past its guaranteed deadline without the key: not judged")
		}
		select {
		case <-renewEvery.C:
		case <-renewUntil:
			break renewing
		}
	}

	awaitClusterCondition(t, 4*ttl*time.Second, "expiry of the unrenewed lease's key", func() error {
		got, getErr := cli.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		if len(got.Kvs) != 0 {
			return &leaseKeyPresentError{Key: key}
		}
		return nil
	})

	if _, err = cli.KeepAliveOnce(ctx, leaseResp.ID); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("KeepAliveOnce on the expired lease: err = %v, want rpctypes.ErrLeaseNotFound", err)
	}
}

func TestEtcd_WatchPut(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)

	watchCtx, watchCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer watchCancel()

	// Create a watch on a key.
	watchCh := cli.Watch(watchCtx, "/watch/key")

	// Put a value to trigger the watch event.
	putCtx, putCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer putCancel()

	_, err := cli.Put(putCtx, "/watch/key", "watched-value")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Verify the watch channel receives a PUT event with correct value.
	select {
	case resp := <-watchCh:
		if resp.Err() != nil {
			t.Fatalf("Watch error: %v", resp.Err())
		}
		if len(resp.Events) == 0 {
			t.Fatal("Watch: expected at least 1 event, got 0")
		}
		ev := resp.Events[0]
		if ev.Type != clientv3.EventTypePut {
			t.Errorf("event type: got %v, want PUT", ev.Type)
		}
		if string(ev.Kv.Key) != "/watch/key" {
			t.Errorf("event key: got %q, want %q", string(ev.Kv.Key), "/watch/key")
		}
		if string(ev.Kv.Value) != "watched-value" {
			t.Errorf("event value: got %q, want %q", string(ev.Kv.Value), "watched-value")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Watch: timed out waiting for event")
	}
}

// nextWatchResponse returns the next response on ch, failing the test on a
// timeout, a closed channel or a response carrying an error.
func nextWatchResponse(t *testing.T, ch clientv3.WatchChan) clientv3.WatchResponse {
	t.Helper()
	select {
	case resp, ok := <-ch:
		if !ok {
			t.Fatal("watch channel closed")
		}
		if err := resp.Err(); err != nil {
			t.Fatalf("watch error: %v", err)
		}
		return resp
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a watch response")
	}
	return clientv3.WatchResponse{}
}

// watchEventKeys renders events as "PUT key" / "DELETE key" for comparison.
func watchEventKeys(events []*clientv3.Event) []string {
	out := make([]string, 0, len(events))
	for _, ev := range events {
		out = append(out, fmt.Sprintf("%s %s", ev.Type, ev.Kv.Key))
	}
	return out
}

// TestEtcd_WatchRangePrevKv watches [key, range_end) with prev_kv: keys
// outside the range are not delivered, and an update and a delete carry the
// previous value.
func TestEtcd_WatchRangePrevKv(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := cli.Put(ctx, "/range/b", "old"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	watchCh := cli.Watch(ctx, "/range/b", clientv3.WithRange("/range/d"), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	if resp := nextWatchResponse(t, watchCh); !resp.Created {
		t.Fatalf("first response not created: %+v", resp)
	}

	for _, kv := range [][2]string{{"/range/a", "1"}, {"/range/b", "new"}, {"/range/d", "1"}, {"/range/c", "1"}, {"/range/e", "1"}} {
		if _, err := cli.Put(ctx, kv[0], kv[1]); err != nil {
			t.Fatalf("Put %s: %v", kv[0], err)
		}
	}
	if _, err := cli.Delete(ctx, "/range/c"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	var events []*clientv3.Event
	for len(events) < 3 {
		events = append(events, nextWatchResponse(t, watchCh).Events...)
	}
	want := []string{"PUT /range/b", "PUT /range/c", "DELETE /range/c"}
	if got := watchEventKeys(events); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("range [/range/b, /range/d) events = %v, want %v", got, want)
	}
	if events[0].PrevKv == nil || string(events[0].PrevKv.Value) != "old" {
		t.Fatalf("update prev_kv = %v, want value old", events[0].PrevKv)
	}
	if events[1].PrevKv != nil {
		t.Fatalf("create prev_kv = %v, want none", events[1].PrevKv)
	}
	if events[2].PrevKv == nil || string(events[2].PrevKv.Value) != "1" {
		t.Fatalf("delete prev_kv = %v, want value 1", events[2].PrevKv)
	}
}

// TestEtcd_WatchReplayOrder replays from a start revision: every response
// carries all the events of one revision, in revision order, so a
// transaction written at one revision arrives in one response, and the
// watch then carries on live.
func TestEtcd_WatchReplayOrder(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	before, err := cli.Get(ctx, "/replay/")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	txn, err := cli.Txn(ctx).Then(
		clientv3.OpPut("/replay/a", "1"),
		clientv3.OpPut("/replay/b", "1"),
		clientv3.OpPut("/replay/c", "1"),
	).Commit()
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	put, err := cli.Put(ctx, "/replay/a", "2")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if txn.Header.Revision <= before.Header.Revision {
		t.Fatalf("transaction revision %d not past %d", txn.Header.Revision, before.Header.Revision)
	}
	startRev := before.Header.Revision + 1

	watchCh := cli.Watch(ctx, "/replay/", clientv3.WithPrefix(), clientv3.WithRev(startRev))

	// Every replayed response carries the events of exactly one revision,
	// all of them, in ascending revision order: a revision never spans two
	// responses, so the transaction's puts arrive together when they share
	// its revision.
	var (
		events  []*clientv3.Event
		lastRev int64
	)
	for len(events) < 4 {
		resp := nextWatchResponse(t, watchCh)
		if len(resp.Events) == 0 {
			t.Fatalf("replayed response without events: %+v", resp)
		}
		rev := resp.Events[0].Kv.ModRevision
		if rev <= lastRev {
			t.Fatalf("revision %d after revision %d: a revision split over responses, or out of order", rev, lastRev)
		}
		for _, ev := range resp.Events {
			if ev.Kv.ModRevision != rev {
				t.Fatalf("one response carries revisions %d and %d: %v", rev, ev.Kv.ModRevision, watchEventKeys(resp.Events))
			}
		}
		lastRev = rev
		events = append(events, resp.Events...)
	}
	if got, want := watchEventKeys(events), []string{"PUT /replay/a", "PUT /replay/b", "PUT /replay/c", "PUT /replay/a"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("replayed events = %v, want %v", got, want)
	}
	if string(events[3].Kv.Value) != "2" || lastRev != put.Header.Revision {
		t.Fatalf("last replayed event = %s at %d, want value 2 at %d", events[3].Kv.Value, lastRev, put.Header.Revision)
	}

	if _, err := cli.Put(ctx, "/replay/z", "live"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	live := nextWatchResponse(t, watchCh)
	if len(live.Events) != 1 || string(live.Events[0].Kv.Key) != "/replay/z" {
		t.Fatalf("live response = %v, want PUT /replay/z", watchEventKeys(live.Events))
	}
}

// TestEtcd_WatchFilters drops puts with the NOPUT filter and deletes with
// the NODELETE filter.
func TestEtcd_WatchFilters(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	noPut := cli.Watch(ctx, "/filter/", clientv3.WithPrefix(), clientv3.WithFilterPut(), clientv3.WithCreatedNotify())
	noDelete := cli.Watch(ctx, "/filter/", clientv3.WithPrefix(), clientv3.WithFilterDelete(), clientv3.WithCreatedNotify())
	for _, ch := range []clientv3.WatchChan{noPut, noDelete} {
		if resp := nextWatchResponse(t, ch); !resp.Created {
			t.Fatalf("first response not created: %+v", resp)
		}
	}

	if _, err := cli.Put(ctx, "/filter/k", "v"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := cli.Delete(ctx, "/filter/k"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	// A last put marks the end for the NODELETE watch.
	if _, err := cli.Put(ctx, "/filter/end", "v"); err != nil {
		t.Fatalf("Put: %v", err)
	}

	if got := watchEventKeys(nextWatchResponse(t, noPut).Events); fmt.Sprint(got) != fmt.Sprint([]string{"DELETE /filter/k"}) {
		t.Fatalf("NOPUT watch delivered %v, want only the delete", got)
	}
	var got []string
	for len(got) < 2 {
		got = append(got, watchEventKeys(nextWatchResponse(t, noDelete).Events)...)
	}
	if want := []string{"PUT /filter/k", "PUT /filter/end"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("NODELETE watch delivered %v, want %v", got, want)
	}
}

// TestEtcd_WatchCompacted cancels a watch whose start revision was
// compacted away, with the compaction revision, which the client reports as
// ErrCompacted.
func TestEtcd_WatchCompacted(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var first, last int64
	for i := range 4 {
		resp, err := cli.Put(ctx, "/compacted/k", fmt.Sprintf("v%d", i))
		if err != nil {
			t.Fatalf("Put: %v", err)
		}
		if i == 0 {
			first = resp.Header.Revision
		}
		last = resp.Header.Revision
	}
	if _, err := cli.Compact(ctx, last); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	select {
	case resp, ok := <-cli.Watch(ctx, "/compacted/k", clientv3.WithRev(first)):
		if !ok {
			t.Fatal("watch channel closed without a response")
		}
		if !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
			t.Fatalf("watch error = %v, want %v", resp.Err(), rpctypes.ErrCompacted)
		}
		if !resp.Canceled || resp.CompactRevision < first {
			t.Fatalf("response canceled=%v compact_revision=%d, want canceled at or above %d", resp.Canceled, resp.CompactRevision, first)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the compacted cancel")
	}
}

// TestEtcd_WatchCreatedAndProgress: Created carries the current revision,
// and a ProgressRequest is answered with an eventless progress notification
// at the current revision, never ahead of the events delivered before it.
// The watch asks no progress_notify, so only the request can answer.
func TestEtcd_WatchCreatedAndProgress(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	put, err := cli.Put(ctx, "/progress/k", "v0")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	watchCh := cli.Watch(ctx, "/progress/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	created := nextWatchResponse(t, watchCh)
	if !created.Created || created.Header.Revision != put.Header.Revision {
		t.Fatalf("created response = created %v at revision %d, want created at the current revision %d", created.Created, created.Header.Revision, put.Header.Revision)
	}

	put, err = cli.Put(ctx, "/progress/k", "v1")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := cli.RequestProgress(ctx); err != nil {
		t.Fatalf("RequestProgress: %v", err)
	}
	// The put's event first, then the answer at the put's revision.
	delivered := created.Header.Revision
	for {
		resp := nextWatchResponse(t, watchCh)
		if resp.IsProgressNotify() {
			if resp.Header.Revision > delivered || resp.Header.Revision != put.Header.Revision {
				t.Fatalf("progress notification at revision %d, want %d after its event was delivered (delivered %d)", resp.Header.Revision, put.Header.Revision, delivered)
			}
			break
		}
		for _, ev := range resp.Events {
			delivered = ev.Kv.ModRevision
		}
	}
}

// TestEtcd_WatchRequireLeader serves a watch opened with require-leader
// while the database's group has a leader.
func TestEtcd_WatchRequireLeader(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	watchCh := cli.Watch(clientv3.WithRequireLeader(ctx), "/leader/k", clientv3.WithCreatedNotify())
	if resp := nextWatchResponse(t, watchCh); !resp.Created {
		t.Fatalf("first response not created: %+v", resp)
	}
	if _, err := cli.Put(ctx, "/leader/k", "v"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := watchEventKeys(nextWatchResponse(t, watchCh).Events); fmt.Sprint(got) != fmt.Sprint([]string{"PUT /leader/k"}) {
		t.Fatalf("require-leader watch delivered %v, want PUT /leader/k", got)
	}
}

// TestEtcd_WatchCancelAndReuseID drives the listener's Watch RPC directly,
// as a client that picks its own watch IDs: a create, its cancel, and a
// create reusing the ID. The answers come in that order, the Canceled at the
// database's current revision, not 0.
func TestEtcd_WatchCancelAndReuseID(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	put, err := cli.Put(ctx, "/cancel/k", "v")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	stream, err := pb.NewWatchClient(cli.ActiveConnection()).Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	create := &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{
		CreateRequest: &pb.WatchCreateRequest{Key: []byte("/cancel/k"), WatchId: 7},
	}}
	cancelReq := &pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{
		CancelRequest: &pb.WatchCancelRequest{WatchId: 7},
	}}
	for _, req := range []*pb.WatchRequest{create, cancelReq, create} {
		if err := stream.Send(req); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}

	var got []string
	for len(got) < 3 {
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after %v: %v", got, err)
		}
		if resp.WatchId != 7 {
			t.Fatalf("response for watch %d, want 7: %v", resp.WatchId, resp)
		}
		switch {
		case resp.Created:
			got = append(got, "created")
		case resp.Canceled:
			if resp.Header.Revision != put.Header.Revision {
				t.Fatalf("Canceled at revision %d, want the current revision %d", resp.Header.Revision, put.Header.Revision)
			}
			got = append(got, "canceled")
		default:
			t.Fatalf("unexpected response %v after %v", resp, got)
		}
	}
	if fmt.Sprint(got) != fmt.Sprint([]string{"created", "canceled", "created"}) {
		t.Fatalf("answers = %v, want created, canceled, created", got)
	}
}

// TestEtcd_WatchLeaseExpiry: a lease left to expire reaches a prev_kv watch
// as a delete event of its key carrying the key's last value.
func TestEtcd_WatchLeaseExpiry(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	watchCh := cli.Watch(ctx, "/expiry/", clientv3.WithPrefix(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	if resp := nextWatchResponse(t, watchCh); !resp.Created {
		t.Fatalf("first response not created: %+v", resp)
	}
	grant, err := cli.Grant(ctx, 2)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := cli.Put(ctx, "/expiry/k", "leased", clientv3.WithLease(grant.ID)); err != nil {
		t.Fatalf("Put with lease: %v", err)
	}

	deadline := time.After(40 * time.Second)
	for {
		select {
		case resp, ok := <-watchCh:
			if !ok || resp.Err() != nil {
				t.Fatalf("watch ended before the expiry: ok=%v err=%v", ok, resp.Err())
			}
			for _, ev := range resp.Events {
				if ev.Type != clientv3.EventTypeDelete {
					continue
				}
				if string(ev.Kv.Key) != "/expiry/k" || ev.PrevKv == nil || string(ev.PrevKv.Value) != "leased" || ev.PrevKv.Lease != int64(grant.ID) {
					t.Fatalf("expiry delete = %s prev_kv %v, want /expiry/k with its leased value", ev.Kv.Key, ev.PrevKv)
				}
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for the lease expiry's delete event")
		}
	}
}

func TestEtcd_MemberList(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Call MemberList and verify at least one member is returned.
	resp, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList: %v", err)
	}
	if len(resp.Members) == 0 {
		t.Error("MemberList: expected at least 1 member, got 0")
	}
}

func TestEtcd_Status(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Call Status and verify a non-error response.
	endpoint := fmt.Sprintf("https://127.0.0.1:%d", etcdPort)
	resp, err := cli.Status(ctx, endpoint)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if resp.Header == nil {
		t.Fatal("Status: response header is nil")
	}
	t.Logf("Status: revision=%d, raftTerm=%d", resp.Header.Revision, resp.RaftTerm)
}

// TestEtcd_StatusFields checks Status against a real node with the upstream
// client: the pinned server version, the database's size, and the serving
// group's term, applied index and leader, each moving as the group does.
func TestEtcd_StatusFields(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	endpoint := fmt.Sprintf("https://127.0.0.1:%d", etcdPort)

	before, err := cli.Status(ctx, endpoint)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if before.Version != "3.5.13" {
		t.Errorf("Version = %q, want %q", before.Version, "3.5.13")
	}
	if before.RaftTerm == 0 {
		t.Error("RaftTerm = 0, want the serving group's current term")
	}
	if before.Header.RaftTerm != before.RaftTerm {
		t.Errorf("Header.RaftTerm = %d, want RaftTerm %d", before.Header.RaftTerm, before.RaftTerm)
	}
	if before.Leader == 0 || before.Leader != before.Header.MemberId {
		t.Errorf("Leader = %d, want this single node's replica %d", before.Leader, before.Header.MemberId)
	}
	if before.RaftAppliedIndex == 0 || before.RaftIndex != before.RaftAppliedIndex {
		t.Errorf("RaftIndex, RaftAppliedIndex = %d, %d, want an equal non-zero applied index", before.RaftIndex, before.RaftAppliedIndex)
	}
	if before.IsLearner {
		t.Error("IsLearner = true on a voting replica")
	}

	key, value := "status-fields/key", "a value of twenty-four"
	put, err := cli.Put(ctx, key, value)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	after, err := cli.Status(ctx, endpoint)
	if err != nil {
		t.Fatalf("Status after put: %v", err)
	}
	if grew, want := after.DbSize-before.DbSize, int64(len(key)+len(value)); grew != want {
		t.Errorf("DbSize grew by %d after a put, want %d (%d to %d)", grew, want, before.DbSize, after.DbSize)
	}
	if after.DbSizeInUse != after.DbSize {
		t.Errorf("DbSizeInUse = %d, want DbSize %d", after.DbSizeInUse, after.DbSize)
	}
	if after.RaftAppliedIndex <= before.RaftAppliedIndex {
		t.Errorf("RaftAppliedIndex = %d after a put, want above %d", after.RaftAppliedIndex, before.RaftAppliedIndex)
	}
	if after.Header.Revision < put.Header.Revision {
		t.Errorf("Header.Revision = %d, want at least the put's %d", after.Header.Revision, put.Header.Revision)
	}
	if after.RaftTerm != before.RaftTerm || after.Leader != before.Leader {
		t.Errorf("term, leader = %d, %d after a put, want unchanged %d, %d", after.RaftTerm, after.Leader, before.RaftTerm, before.Leader)
	}
}

// TestEtcd_MemberListServingGroup checks that MemberList lists the database's
// serving group, which on one node is that node's replica alone, and that the
// member is the one Status names as leader.
func TestEtcd_MemberListServingGroup(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	list, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList: %v", err)
	}
	st, err := cli.Status(ctx, fmt.Sprintf("https://127.0.0.1:%d", etcdPort))
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	// The database is served by the system group, on this single node a
	// group of one voting member: the node itself.
	if len(list.Members) != 1 {
		t.Fatalf("len(Members) = %d, want the serving group's 1 member: %v", len(list.Members), list.Members)
	}
	m := list.Members[0]
	if m.ID != st.Leader || m.ID != list.Header.MemberId {
		t.Errorf("member ID = %d, want the group's leader %d and the header's member %d", m.ID, st.Leader, list.Header.MemberId)
	}
	if len(m.PeerURLs) != 1 || m.PeerURLs[0] == "" {
		t.Errorf("PeerURLs = %v, want the replica's Raft address", m.PeerURLs)
	}
}

// startThreeNodesWithEtcd starts a three-node cluster on the etcd-enabled
// binary and creates database "etcd-test" with its etcd listener on the
// returned port. It returns the nodes' admin ports.
func startThreeNodesWithEtcd(t *testing.T) (adminPorts []int, etcdPort int, ca *testCA) {
	t.Helper()
	bin := buildBinaryWithEtcd(t)
	ca = generateTestCA(t)
	cfgPath := writeNoneSealConfig(t)
	ports := allocatePorts(t, 3)
	adminPorts = allocateTCPPorts(t, 3)
	grpcPorts := allocateTCPPorts(t, 3)
	etcdPort = allocateTCPPorts(t, 1)[0]
	peersFlag := buildPeersFlag(ports)
	nodeTLS, memberIDs := ca.clusterNodeTLS(t, len(ports))
	dataDirs := make([]string, 3)

	for i := range 3 {
		dataDirs[i] = t.TempDir()
		args := []string{
			"start",
			"--config", cfgPath,
			"--listen", fmt.Sprintf("0.0.0.0:%d", ports[i]),
			"--raft-address", fmt.Sprintf("127.0.0.1:%d", ports[i]),
			"--data-dir", dataDirs[i],
			"--sm", "mvcc",
			"--discovery", "static",
			"--peers", peersFlag,
			"--member-identities", memberIDs,
			"--shard-id", "1",
			"--replica-id", fmt.Sprintf("%d", i+1),
			"--admin-port", fmt.Sprintf("%d", adminPorts[i]),
			"--grpc-port", fmt.Sprintf("%d", grpcPorts[i]),
		}
		args = append(args, nodeTLS[i]...)
		startNode(t, bin, args, fmt.Sprintf("[etcd-node%d] ", i+1))
	}

	var sealWg sync.WaitGroup
	sealWg.Add(3)
	for i := range 3 {
		go func(idx int) {
			defer sealWg.Done()
			waitForBarrierStatusReachable(t, ca, adminPorts[idx], 90*time.Second)
			initAndUnsealBarrier(t, ca, adminPorts[idx], "")
		}(i)
	}
	sealWg.Wait()
	for i, dir := range dataDirs {
		waitForHealthy(t, dir, 60*time.Second)
		waitForAdmin(t, ca.Pool, adminPorts[i], 90*time.Second)
	}
	leaderPort := waitForLeaderViaAdmin(t, ca, adminPorts, 60*time.Second)
	warmupWrite(t, ca, leaderPort, 15*time.Second)

	createDatabaseWithEtcd(t, ca, leaderPort, "etcd-test", etcdPort)
	waitForEtcdReady(t, ca, etcdPort, 60*time.Second)
	return adminPorts, etcdPort, ca
}

// systemGroup is the system Raft group (--shard-id 1). A database of a tenant
// that is not raft-isolated is a keyspace of the shared store this group
// replicates, whatever backend it names, so this group serves it.
const systemGroup = 1

// databaseGroup returns the Raft group that serves the test database, the
// system group, after checking the node on adminPort holds it.
func databaseGroup(t *testing.T, client *http.Client, adminPort int) uint64 {
	t.Helper()
	nodeStatus, raw := httpStatusRaw(t, client, adminPort)
	shards, _ := nodeStatus["shards"].([]interface{})
	for _, s := range shards {
		shard, ok := s.(map[string]interface{})
		if !ok {
			continue
		}
		if id, _ := shard["shard_id"].(float64); id == systemGroup {
			return systemGroup
		}
	}
	t.Fatalf("node on admin port %d does not report the system group %d that serves the database: %s", adminPort, systemGroup, raw)
	return 0
}

// TestEtcd_StatusLeaderAfterTransfer moves the serving group's leadership to
// another member and checks that Status reports the new leader in a newer
// term, as the group itself does, and that MemberList still lists the group.
func TestEtcd_StatusLeaderAfterTransfer(t *testing.T) {
	adminPorts, etcdPort, ca := startThreeNodesWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	endpoint := fmt.Sprintf("https://127.0.0.1:%d", etcdPort)
	httpc := mtlsHTTPClient(t, ca, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var before *clientv3.StatusResponse
	deadline := time.Now().Add(60 * time.Second)
	for {
		st, err := cli.Status(ctx, endpoint)
		if err == nil && st.Leader != 0 {
			before = st
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Status never named a leader: %v, %v", st, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	list, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList: %v", err)
	}
	if len(list.Members) != 3 {
		t.Fatalf("len(Members) = %d, want the serving group's 3 members", len(list.Members))
	}
	var target uint64
	for _, m := range list.Members {
		if m.ID != before.Leader {
			target = m.ID
			break
		}
	}
	group := databaseGroup(t, httpc, adminPorts[0])

	// One transfer request is not enough: the group can change leaders on its
	// own around the request (an election just after start, a transfer that
	// times out), so the request is repeated until Status names the target
	// (#2434).

	var after *clientv3.StatusResponse
	var lastTransfer string
	deadline = time.Now().Add(90 * time.Second)
	for {
		st, err := cli.Status(ctx, endpoint)
		if err == nil && st.Leader == target {
			after = st
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Status never named replica %d leader of group %d after the transfer: %v, %v; last transfer: %q", target, group, st, err, lastTransfer)
		}
		if err == nil && st.Leader != 0 {
			lastTransfer = transferLeadership(t, httpc, adminPorts, group, target)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if after.RaftTerm <= before.RaftTerm {
		t.Errorf("RaftTerm = %d after the transfer, want above %d", after.RaftTerm, before.RaftTerm)
	}
	if after.Header.MemberId != before.Header.MemberId {
		t.Errorf("Header.MemberId = %d, want the serving host's replica %d", after.Header.MemberId, before.Header.MemberId)
	}
	again, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList after the transfer: %v", err)
	}
	if len(again.Members) != 3 {
		t.Errorf("len(Members) = %d after the transfer, want 3", len(again.Members))
	}
}

// transferLeadership asks each admin port in turn to move group's leadership
// to replica target, until one accepts. It returns "" then, and the last
// refusal otherwise.
func transferLeadership(t *testing.T, httpc *http.Client, adminPorts []int, group, target uint64) string {
	t.Helper()
	body, err := json.Marshal(map[string]uint64{"shard_id": group, "replica_id": target})
	if err != nil {
		t.Fatalf("marshal transfer request: %v", err)
	}
	var last string
	for _, port := range adminPorts {
		resp, err := httpc.Post(fmt.Sprintf("https://127.0.0.1:%d/membership/transfer-leadership", port), "application/json", bytes.NewReader(body))
		if err != nil {
			last = err.Error()
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return ""
		}
		last = fmt.Sprintf("status %d: %s", resp.StatusCode, b)
	}
	return last
}

// TestEtcd_LeaderChangeAnswersUnavailable moves the serving group's leadership
// from member to member while a client reads, writes and uses leases. Every
// call either succeeds or answers UNAVAILABLE, as etcd's do, so the client
// never takes a leader change for a server fault.
func TestEtcd_LeaderChangeAnswersUnavailable(t *testing.T) {
	const wantChanges = 6
	adminPorts, etcdPort, ca := startThreeNodesWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	endpoint := fmt.Sprintf("https://127.0.0.1:%d", etcdPort)
	httpc := mtlsHTTPClient(t, ca, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	list, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList: %v", err)
	}
	group := databaseGroup(t, httpc, adminPorts[0])

	// clientv3 opens a failed keep-alive stream again whether it failed with
	// Unavailable or Internal, so the keep-alive goes out on the client's
	// connection directly, where its code can be seen.
	keepAlive := func(id clientv3.LeaseID) error {
		callCtx, done := context.WithCancel(ctx)
		defer done()
		stream, err := pb.NewLeaseClient(cli.ActiveConnection()).LeaseKeepAlive(callCtx)
		if err != nil {
			return err
		}
		if err := stream.Send(&pb.LeaseKeepAliveRequest{ID: int64(id)}); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		_, err = stream.Recv()
		return err
	}
	granted, err := cli.Grant(ctx, 600)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	calls := map[string]func() error{
		"get":    func() error { _, err := cli.Get(ctx, "lc/", clientv3.WithPrefix()); return err },
		"put":    func() error { _, err := cli.Put(ctx, "lc/put", "v"); return err },
		"txn":    func() error { _, err := cli.Txn(ctx).Then(clientv3.OpPut("lc/txn", "v")).Commit(); return err },
		"delete": func() error { _, err := cli.Delete(ctx, "lc/put"); return err },
		"grant and revoke": func() error {
			l, err := cli.Grant(ctx, 60)
			if err != nil {
				return err
			}
			_, err = cli.Revoke(ctx, l.ID)
			return err
		},
		"keep-alive":   func() error { return keepAlive(granted.ID) },
		"time-to-live": func() error { _, err := cli.TimeToLive(ctx, granted.ID); return err },
	}
	// A delete is refused until every node reports the etcd-txn feature, and
	// a leader change delays that report: start from a cluster that serves
	// every call.
	for name, call := range calls {
		deadline := time.Now().Add(30 * time.Second)
		for err := call(); err != nil; err = call() {
			if time.Now().After(deadline) {
				t.Fatalf("%s before any leader change: %v", name, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	succeeded := map[string]int{}
	unavailable := 0
	for name, call := range calls {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := call()
				mu.Lock()
				switch etcdErrorCode(err) {
				case codes.OK:
					succeeded[name]++
				case codes.Unavailable:
					unavailable++
				default:
					t.Errorf("%s during a leader change: %v, want success or Unavailable", name, err)
				}
				mu.Unlock()
				time.Sleep(5 * time.Millisecond)
			}
		})
	}

	changes, last, refusal := 0, uint64(0), ""
	for deadline := time.Now().Add(2 * time.Minute); changes < wantChanges && time.Now().Before(deadline); {
		if st, err := cli.Status(ctx, endpoint); err == nil && st.Leader != 0 {
			if last != 0 && st.Leader != last {
				changes++
			}
			last = st.Leader
			i := slices.IndexFunc(list.Members, func(m *pb.Member) bool { return m.ID == last })
			refusal = transferLeadership(t, httpc, adminPorts, group, list.Members[(i+1)%len(list.Members)].ID)
		}
		time.Sleep(500 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	if changes < wantChanges {
		t.Fatalf("leadership moved %d times, want %d; last transfer refusal: %q", changes, wantChanges, refusal)
	}
	for name := range calls {
		if succeeded[name] == 0 {
			t.Errorf("%s never succeeded across %d leader changes", name, changes)
		}
	}
	t.Logf("%d leader changes, successes %v, %d Unavailable", changes, succeeded, unavailable)
}

// etcdErrorCode is the gRPC code of an error clientv3 returned, which it
// turns into an rpctypes.EtcdError when the message is one of etcd's own.
func etcdErrorCode(err error) codes.Code {
	var known rpctypes.EtcdError
	if errors.As(err, &known) {
		return known.Code()
	}
	return status.Code(err)
}

func TestEtcd_AuthStatus(t *testing.T) {
	_, etcdPort, ca := startSingleNodeWithEtcd(t)
	cli := newEtcdClient(t, ca, etcdPort)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// The etcd Auth service is not served: callers authenticate with their
	// client certificate through the node's authenticator chain, and an RPC
	// the listener does not serve is refused rather than answered by a stub
	// claiming authentication is off.
	if _, err := cli.AuthStatus(ctx); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AuthStatus: err = %v, want PermissionDenied", err)
	}
}

func TestEtcd_TwoDatabases_Isolated(t *testing.T) {
	bin := buildBinaryWithEtcd(t)
	ca := generateTestCA(t)
	raftPorts := allocatePorts(t, 1)
	adminPorts := allocateTCPPorts(t, 1)
	grpcPorts := allocateTCPPorts(t, 1)
	etcdPorts := allocateTCPPorts(t, 2)
	dataDir := t.TempDir()

	args := []string{
		"start",
		"--listen", fmt.Sprintf("0.0.0.0:%d", raftPorts[0]),
		"--raft-address", fmt.Sprintf("127.0.0.1:%d", raftPorts[0]),
		"--data-dir", dataDir,
		"--sm", "mvcc",
		"--discovery", "static",
		"--peers", fmt.Sprintf("1=127.0.0.1:%d", raftPorts[0]),
		"--shard-id", "1",
		"--replica-id", "1",
		"--admin-port", fmt.Sprintf("%d", adminPorts[0]),
		"--grpc-port", fmt.Sprintf("%d", grpcPorts[0]),
	}
	args = append(args, ca.tlsFlags(t)...)

	startNode(t, bin, args, "[etcd-iso] ")
	bootstrapNodes(t, ca, adminPorts[0])
	waitForHealthy(t, dataDir, 30*time.Second)
	waitForAdmin(t, ca.Pool, adminPorts[0], 90*time.Second)
	waitForLeaderViaAdmin(t, ca, []int{adminPorts[0]}, 60*time.Second)
	warmupWrite(t, ca, adminPorts[0], 15*time.Second)

	// Create two databases, each with etcd enabled on different ports.
	createDatabaseWithEtcd(t, ca, adminPorts[0], "etcd-db1", etcdPorts[0])
	createDatabaseWithEtcd(t, ca, adminPorts[0], "etcd-db2", etcdPorts[1])

	waitForEtcdReady(t, ca, etcdPorts[0], 30*time.Second)
	waitForEtcdReady(t, ca, etcdPorts[1], 30*time.Second)

	cli1 := newEtcdClient(t, ca, etcdPorts[0])
	cli2 := newEtcdClient(t, ca, etcdPorts[1])

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Put a key via database 1's etcd endpoint.
	_, err := cli1.Put(ctx, "/multi/key1", "db1-value")
	if err != nil {
		t.Fatalf("Put to db1: %v", err)
	}

	// Put a different key via database 2's etcd endpoint.
	_, err = cli2.Put(ctx, "/multi/key2", "db2-value")
	if err != nil {
		t.Fatalf("Put to db2: %v", err)
	}

	// Verify database 1's key is readable from endpoint 1.
	resp1, err := cli1.Get(ctx, "/multi/key1")
	if err != nil {
		t.Fatalf("Get from db1: %v", err)
	}
	if len(resp1.Kvs) != 1 {
		t.Fatalf("db1 Get: expected 1 kv, got %d", len(resp1.Kvs))
	}
	if string(resp1.Kvs[0].Value) != "db1-value" {
		t.Errorf("db1 value: got %q, want %q", string(resp1.Kvs[0].Value), "db1-value")
	}

	// Verify database 2's key is readable from endpoint 2.
	resp2, err := cli2.Get(ctx, "/multi/key2")
	if err != nil {
		t.Fatalf("Get from db2: %v", err)
	}
	if len(resp2.Kvs) != 1 {
		t.Fatalf("db2 Get: expected 1 kv, got %d", len(resp2.Kvs))
	}
	if string(resp2.Kvs[0].Value) != "db2-value" {
		t.Errorf("db2 value: got %q, want %q", string(resp2.Kvs[0].Value), "db2-value")
	}

	// Each endpoint serves exactly its own database's keyspace. The two
	// databases share one Raft shard, but each listener resolves its
	// database's "<tenant>/<database>/" namespace, so a key written through
	// one endpoint is not visible through the other. This test used to
	// assert the opposite: both listeners served the raw shard.
	resp1Cross, err := cli1.Get(ctx, "/multi/key2")
	if err != nil {
		t.Fatalf("Get db2 key from db1 endpoint: %v", err)
	}
	if len(resp1Cross.Kvs) != 0 {
		t.Fatalf("db1's endpoint read db2's key: %q", resp1Cross.Kvs[0].Value)
	}

	resp2Cross, err := cli2.Get(ctx, "/multi/key1")
	if err != nil {
		t.Fatalf("Get db1 key from db2 endpoint: %v", err)
	}
	if len(resp2Cross.Kvs) != 0 {
		t.Fatalf("db2's endpoint read db1's key: %q", resp2Cross.Kvs[0].Value)
	}

	// A prefix read over the whole keyspace is confined as well.
	all, err := cli1.Get(ctx, "", clientv3.WithFromKey())
	if err != nil {
		t.Fatalf("Get all from db1 endpoint: %v", err)
	}
	for _, kv := range all.Kvs {
		if string(kv.Key) != "/multi/key1" {
			t.Errorf("db1's endpoint returned a key outside its database: %q", kv.Key)
		}
	}
}
