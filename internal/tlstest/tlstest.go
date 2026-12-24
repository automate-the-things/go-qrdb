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

// Package tlstest builds the listener configurations of tests with the
// constructor of pkg/tlsconfig. The servers refuse any other.
package tlstest

import (
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// Listener builds a listener's configuration from opts. roots, which may be
// nil, is what a node or a test that dials with the same configuration
// verifies its peer against.
func Listener(t testing.TB, roots *x509.CertPool, opts tlsconfig.ServerOptions) *tls.Config {
	t.Helper()
	cfg, err := tlsconfig.Server(opts)
	if err != nil {
		t.Fatalf("build the listener's TLS configuration: %v", err)
	}
	cfg.RootCAs = roots
	return cfg
}

// Rebuild is Listener for a fixture that hands out a finished configuration:
// it builds what the constructor makes of cfg's choices, and keeps what cfg
// dials with.
func Rebuild(t testing.TB, cfg *tls.Config) *tls.Config {
	t.Helper()
	own := Listener(t, cfg.RootCAs, tlsconfig.ServerOptions{
		Certificates:          cfg.Certificates,
		GetCertificate:        cfg.GetCertificate,
		GetConfigForClient:    cfg.GetConfigForClient,
		ClientAuth:            cfg.ClientAuth,
		ClientCAs:             cfg.ClientCAs,
		NextProtos:            cfg.NextProtos,
		VerifyPeerCertificate: cfg.VerifyPeerCertificate,
		VerifyConnection:      cfg.VerifyConnection,
	})
	own.ServerName = cfg.ServerName
	own.GetClientCertificate = cfg.GetClientCertificate
	return own
}
