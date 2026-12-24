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

package tlstest

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// TestRebuildKeepsTheChoicesAndSetsThePolicy proves a fixture's choices survive
// the constructor while its own TLS version does not.
func TestRebuildKeepsTheChoicesAndSetsThePolicy(t *testing.T) {
	roots, clients := x509.NewCertPool(), x509.NewCertPool()
	noCert := func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return nil, nil }

	got := Rebuild(t, &tls.Config{
		Certificates:         []tls.Certificate{{Certificate: [][]byte{{1}}}},
		ClientAuth:           tls.RequireAndVerifyClientCert,
		ClientCAs:            clients,
		RootCAs:              roots,
		ServerName:           "node",
		GetClientCertificate: noCert,
		MinVersion:           tls.VersionTLS12,
	})

	if got.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion = %#x, want TLS 1.3", got.MinVersion)
	}
	if got.ClientAuth != tls.RequireAndVerifyClientCert || got.ClientCAs != clients {
		t.Errorf("client policy = %v with pool %p, want it unchanged", got.ClientAuth, got.ClientCAs)
	}
	if got.RootCAs != roots || got.ServerName != "node" || got.GetClientCertificate == nil {
		t.Error("the dialling half of the configuration was lost")
	}
}

// TestListenerUsesTheConstructor proves Listener adds the roots to exactly what
// the constructor builds.
func TestListenerUsesTheConstructor(t *testing.T) {
	roots := x509.NewCertPool()
	got := Listener(t, roots, tlsconfig.ServerOptions{Certificates: []tls.Certificate{{Certificate: [][]byte{{1}}}}})
	if got.RootCAs != roots || got.MinVersion != tls.VersionTLS13 {
		t.Errorf("RootCAs = %p, MinVersion = %#x", got.RootCAs, got.MinVersion)
	}
}

// failingTB records the fatal message of a helper and ends the goroutine that
// called it, as the testing package does.
type failingTB struct {
	testing.TB
	message string
}

// Fatalf implements testing.TB.
func (f *failingTB) Fatalf(format string, args ...any) {
	f.message = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// TestListenerFailsTheTestOnARefusedOption proves an option the constructor
// refuses ends the test and names the option.
func TestListenerFailsTheTestOnARefusedOption(t *testing.T) {
	tb := &failingTB{TB: t}
	returned := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		Listener(tb, nil, tlsconfig.ServerOptions{})
		returned = true
	}()
	<-done

	if returned {
		t.Error("Listener returned a configuration without a certificate")
	}
	if !strings.Contains(tb.message, "Certificates") {
		t.Errorf("fatal message = %q, want it to name the refused option", tb.message)
	}
}
