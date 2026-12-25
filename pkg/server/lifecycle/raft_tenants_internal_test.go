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

package lifecycle

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"strings"
	"testing"
)

// TestComposeKeySender_RefusedTLSConfigurationDoesNotSend: an identity that
// can sign but holds no certificate would present nothing to a peer, so the
// sender is off and the warning names the reason. The receiver refuses such an
// identity first in ComposeRaftTenantCluster, so only a direct call meets it.
func TestComposeKeySender_RefusedTLSConfigurationDoesNotSend(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	sender := composeKeySender(RaftTenantClusterConfig{
		Services:   &Node{},
		RaftAddr:   "127.0.0.1:63001",
		CACertPool: x509.NewCertPool(),
		Identity:   &tls.Certificate{PrivateKey: key},
	}, slog.New(slog.NewTextHandler(&logs, nil)))
	if sender != nil {
		t.Fatal("composed a sender whose identity holds no certificate")
	}
	got := logs.String()
	for _, want := range []string{"level=WARN", "sender TLS configuration refused", "holds no certificate"} {
		if !strings.Contains(got, want) {
			t.Errorf("logs = %q; want them to contain %q", got, want)
		}
	}
}
