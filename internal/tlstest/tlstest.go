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
