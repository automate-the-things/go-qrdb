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

//go:build etcdconformance

package cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestFromEnv(t *testing.T) {
	full := map[string]string{
		EnvEndpoints: "https://192.0.2.11:2379,https://192.0.2.12:2379",
		EnvCA:        "ca.pem", EnvCert: "admin.pem", EnvKey: "admin-key.pem",
	}
	c, err := FromEnv(func(k string) string { return full[k] })
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Endpoints) != 2 || c.CAFile != "ca.pem" || c.CertFile != "admin.pem" || c.KeyFile != "admin-key.pem" {
		t.Fatalf("FromEnv = %+v", c)
	}
	again, err := FromEnv(func(k string) string {
		for _, line := range strings.Split(c.Env(), "\n") {
			if name, v, ok := strings.Cut(line, "="); ok && name == k {
				return v
			}
		}
		return ""
	})
	if err != nil || strings.Join(again.Endpoints, ",") != full[EnvEndpoints] || again.KeyFile != c.KeyFile {
		t.Fatalf("Env does not read back: %+v, %v", again, err)
	}
	for name, tc := range map[string]struct{ key, value, want string }{
		"no endpoints": {EnvEndpoints, "", EnvEndpoints},
		"no key":       {EnvKey, "", EnvKey},
		"plaintext":    {EnvEndpoints, "http://192.0.2.11:2379", "not an https URL"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := FromEnv(func(k string) string {
				if k == tc.key {
					return tc.value
				}
				return full[k]
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want one naming %q", err, tc.want)
			}
		})
	}
}

// adminServer is a TLS admin API that answers the create with createStatus
// after refusals 503s, and records every request.
type adminServer struct {
	mu           sync.Mutex
	refusals     int
	createStatus int
	requests     []string
	listenAddr   string
}

func (a *adminServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.requests = append(a.requests, r.Method+" "+r.URL.Path)
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/databases" && a.refusals > 0:
		a.refusals--
		http.Error(w, "feature cluster-shard-ids is not active yet", http.StatusServiceUnavailable)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/databases" && body["backend"] == "raft":
		w.WriteHeader(a.createStatus)
	case r.Method == http.MethodPatch && r.URL.Path == "/v1/databases/conformance/etcd" && body["enabled"] == true:
		a.listenAddr, _ = body["listenAddr"].(string)
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "unexpected", http.StatusNotFound)
	}
}

// upOptions starts a against a TLS test server and returns options that
// reach it with a client certificate written for the test.
func upOptions(t *testing.T, a *adminServer) Options {
	t.Helper()
	srv := httptest.NewTLSServer(a)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	write := func(name, kind string, der []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "admin"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	p, _ := strconv.Atoi(port)
	return Options{
		Nodes: []string{host, host, host}, AdminPort: p, EtcdPort: 2379, Database: "conformance",
		CAFile:   write("ca.pem", "CERTIFICATE", srv.Certificate().Raw),
		CertFile: write("admin.pem", "CERTIFICATE", der),
		KeyFile:  write("admin-key.pem", "EC PRIVATE KEY", keyDER),
		Timeout:  10 * time.Second,
	}
}

// TestUp_CreatesThenEnablesOnEveryAddress pins Up's order: the create, asked
// again while the cluster refuses it as not ready, then the enable on the
// wildcard address, then a wait for every node's listener.
func TestUp_CreatesThenEnablesOnEveryAddress(t *testing.T) {
	a := &adminServer{refusals: 2, createStatus: http.StatusCreated}
	opts := upOptions(t, a)
	var asked []string
	opts.serving = func(_ context.Context, _ Config, endpoint string) error {
		asked = append(asked, endpoint)
		return nil
	}
	c, err := Up(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"POST /v1/databases", "POST /v1/databases", "POST /v1/databases", "PATCH /v1/databases/conformance/etcd"}
	if strings.Join(a.requests, ";") != strings.Join(want, ";") {
		t.Fatalf("requests = %q, want %q", a.requests, want)
	}
	if a.listenAddr != "0.0.0.0:2379" {
		t.Fatalf("listener enabled on %q, want every address of each node", a.listenAddr)
	}
	if len(c.Endpoints) != 3 || len(asked) != 3 || c.Endpoints[0] != "https://"+opts.Nodes[0]+":2379" {
		t.Fatalf("endpoints %q, asked %q: want each node's listener, each waited for", c.Endpoints, asked)
	}
}

// TestUp_RefusalIsTheVerdict pins that a create refused for any reason but
// readiness ends Up, with no enable.
func TestUp_RefusalIsTheVerdict(t *testing.T) {
	a := &adminServer{createStatus: http.StatusConflict}
	opts := upOptions(t, a)
	opts.serving = func(context.Context, Config, string) error { t.Fatal("waited on a database never created"); return nil }
	if _, err := Up(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "status 409") {
		t.Fatalf("err = %v, want the create's refusal", err)
	}
	if len(a.requests) != 1 {
		t.Fatalf("requests = %q, want the one create", a.requests)
	}
}
