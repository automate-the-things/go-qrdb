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

package sdk

import (
	"crypto/tls"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestWithTLSConfig_SetsTransportOption(t *testing.T) {
	opts := &clientOptions{}
	WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13})(opts)
	if len(opts.transportOpts) != 1 {
		t.Errorf("expected 1 transport option, got %d", len(opts.transportOpts))
	}
}

func TestWithTLSServerName_SetsTransportOption(t *testing.T) {
	opts := &clientOptions{}
	WithTLSServerName("acme.qrdb.test")(opts)
	if got := transport.ApplyOptions(opts.transportOpts...).TLSServerName; got != "acme.qrdb.test" {
		t.Errorf("TLSServerName = %q, want the name set", got)
	}
}

func TestClientOptions_Accumulate(t *testing.T) {
	opts := &clientOptions{}
	for _, opt := range []ClientOption{
		WithAddress("https://localhost:8080"),
		WithTimeout(10 * time.Second),
		WithTLS("/c.pem", "/k.pem", "/ca.pem"),
	} {
		opt(opts)
	}
	if len(opts.transportOpts) != 3 {
		t.Errorf("expected 3 transport options, got %d", len(opts.transportOpts))
	}
}
