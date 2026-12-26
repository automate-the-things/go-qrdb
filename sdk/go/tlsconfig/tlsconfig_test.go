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

package tlsconfig_test

import (
	"crypto/tls"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/tlsconfig"
)

// TestReexport proves an embedder reaches the constructor and its typed
// refusal through sdk/go alone.
func TestReexport(t *testing.T) {
	cfg, err := tlsconfig.Client(tlsconfig.ClientOptions{NextProtos: []string{"x"}})
	if err != nil {
		t.Fatalf("Client: %v", err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion = %x, want TLS 1.3", cfg.MinVersion)
	}
	var refused *tlsconfig.OptionError
	if _, err := tlsconfig.Server(tlsconfig.ServerOptions{}); !errors.As(err, &refused) {
		t.Errorf("Server without a certificate: %v, want *OptionError", err)
	}
	if _, err := tlsconfig.QUIC(tlsconfig.QUICOptions{}); !errors.As(err, &refused) {
		t.Errorf("QUIC without a role: %v, want *OptionError", err)
	}
}
