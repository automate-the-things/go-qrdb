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
