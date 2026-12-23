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

package server

import (
	"crypto/tls"
	"crypto/x509"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/clustertls"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// testServerCA is a self-signed CeremonyCA shared across the orchestrator
// tests. Because qrdb transports are TLS-only, the start paths auto-provision
// a server certificate from the node's CeremonyCA when no explicit TLS config
// is supplied; tests that start a protocol without WithTLS pass this CA via
// WithCeremonyCA so the listener comes up with an auto-provisioned TLS 1.3
// certificate instead of failing closed. It is built once at package init; a
// failure here is a programming error, so mustTestCeremonyCA panics.
var testServerCA = mustTestCeremonyCA()

// mustTestCeremonyCA generates a fresh CA and wraps it in a ceremony.LocalCA.
func mustTestCeremonyCA() ceremony.CeremonyCA {
	caCertPEM, caKeyPEM, _, _, err := clustertls.GenerateCA(clustertls.CAValidity)
	if err != nil {
		panic("server test CA: generate CA: " + err.Error())
	}
	ca, err := ceremony.NewLocalCA(caCertPEM, caKeyPEM)
	if err != nil {
		panic("server test CA: new local CA: " + err.Error())
	}
	return ca
}

// testServerCAPool returns an x509 pool trusting testServerCA, so a client can
// verify a certificate auto-provisioned from it.
func testServerCAPool(t *testing.T) *x509.CertPool {
	t.Helper()
	caPEM, err := testServerCA.CABundle()
	if err != nil {
		t.Fatalf("server test CA bundle: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("server test CA bundle: no certificate appended to pool")
	}
	return pool
}

// testAutoProvisionClientTLSOption returns the SDK transport option a client
// uses to trust a server certificate auto-provisioned from testServerCA,
// verifying it under the "localhost" SAN.
func testAutoProvisionClientTLSOption(t *testing.T) transport.Option {
	t.Helper()
	return transport.WithTLSConfig(&tls.Config{
		RootCAs:    testServerCAPool(t),
		ServerName: "localhost",
		MinVersion: tls.VersionTLS13,
	})
}
