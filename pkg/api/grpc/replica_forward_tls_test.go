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

package grpc

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
)

// TestReplicaForwarder_ChecksItsPeer proves what the forwarder's TLS client
// accepts of a member and what it refuses, and that a member it accepts
// always receives this node's certificate.
func TestReplicaForwarder_ChecksItsPeer(t *testing.T) {
	ca, other := replicaforwardtest.NewCA(t), replicaforwardtest.NewCA(t)
	tests := []struct {
		name    string
		server  func() *tls.Config
		refused string // in the error; empty when the member is accepted
	}{
		{"member", func() *tls.Config { return ca.TLS(t, "node-1") }, ""},
		{"member that names another issuer", func() *tls.Config {
			cfg := ca.TLS(t, "node-1")
			cfg.ClientAuth, cfg.ClientCAs = tls.RequireAnyClientCert, other.Pool
			return cfg
		}, ""},
		{"TLS 1.2 only", func() *tls.Config {
			cfg := ca.TLS(t, "node-1")
			cfg.MinVersion, cfg.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
			return cfg
		}, "protocol version"},
		{"certificate from another CA", func() *tls.Config { return other.TLS(t, "node-1") }, "unknown authority"},
	}
	static := ca.TLS(t, "node-a")
	hook := &tls.Config{GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &static.Certificates[0], nil
	}}
	for identity, nodeTLS := range map[string]*tls.Config{"static": static, "hook": hook} {
		f := NewReplicaForwarder(replicaforward.Config{RootCAs: ca.Pool, Timeout: 3 * time.Second}, nodeTLS)
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: f.clientTLS}}
		t.Cleanup(client.CloseIdleConnections)
		for _, tt := range tests {
			t.Run(identity+"/"+tt.name, func(t *testing.T) {
				var presented atomic.Value
				srv := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
					presented.Store(r.TLS.PeerCertificates[0].URIs[0].Path)
				}))
				srv.TLS = tt.server()
				srv.StartTLS()
				t.Cleanup(srv.Close)

				resp, err := client.Get(srv.URL)
				if err == nil {
					_ = resp.Body.Close()
				}
				if tt.refused != "" {
					if err == nil || !strings.Contains(err.Error(), tt.refused) {
						t.Fatalf("error = %v, want a refusal naming %q", err, tt.refused)
					}
					if presented.Load() != nil {
						t.Fatal("a request reached the refused server")
					}
					return
				}
				if err != nil {
					t.Fatalf("a member was refused: %v", err)
				}
				if got := presented.Load(); got != "/node/node-a" {
					t.Fatalf("the member was presented %v, want node-a's certificate", got)
				}
			})
		}
	}
}

// TestReplicaForwarder_EmptyNodeCertificateForwardsNothing proves a node
// certificate that cannot be presented leaves the forwarder without a signing
// key, so it forwards nothing: it never dials without the certificate.
func TestReplicaForwarder_EmptyNodeCertificateForwardsNothing(t *testing.T) {
	nodeTLS := replicaforwardtest.NewCA(t).TLS(t, "node-a")
	nodeTLS.Certificates[0].Certificate = nil
	if f := NewReplicaForwarder(replicaforward.Config{Timeout: time.Second}, nodeTLS); f.key != nil {
		t.Fatal("the forwarder kept a signing key without a certificate to present")
	}
}
