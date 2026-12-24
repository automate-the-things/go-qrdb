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

package listenertls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

func built(t *testing.T, mode tls.ClientAuthType) *tls.Config {
	t.Helper()
	cfg, err := tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{{}},
		ClientAuth:   mode,
		ClientCAs:    x509.NewCertPool(),
	})
	if err != nil {
		t.Fatalf("Server: %v", err)
	}
	return cfg
}

func TestAccept_RefusesWhatTheConstructorDidNotBuild(t *testing.T) {
	for name, change := range map[string]func(*tls.Config){
		"no floor":               func(c *tls.Config) { c.MinVersion = 0 },
		"a TLS 1.2 floor":        func(c *tls.Config) { c.MinVersion = tls.VersionTLS12 },
		"a ceiling":              func(c *tls.Config) { c.MaxVersion = tls.VersionTLS13 },
		"library key exchanges":  func(c *tls.Config) { c.CurvePreferences = nil },
		"one key exchange":       func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{tls.X25519} },
		"session tickets":        func(c *tls.Config) { c.SessionTicketsDisabled = false },
		"no client pool":         func(c *tls.Config) { c.ClientCAs = nil },
		"no certificate":         func(c *tls.Config) { c.Certificates = nil },
		"a literal with a floor": func(c *tls.Config) { *c = tls.Config{MinVersion: tls.VersionTLS13, Certificates: c.Certificates} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := built(t, tls.RequireAndVerifyClientCert)
			change(cfg)
			got, err := Accept(cfg)
			var refused *tlsconfig.NotBuiltError
			if !errors.As(err, &refused) {
				t.Fatalf("Accept = %v, %T(%v), want *tlsconfig.NotBuiltError", got, err, err)
			}
			if refused.Reason == "" {
				t.Fatal("the refusal gives no reason")
			}
		})
	}
}

// TestAccept_RefusesAClientPolicyAddedAfterwards: a listener built to ask for
// no client certificate issues tickets, so turning verification on afterwards
// would let a peer resume past the check.
func TestAccept_RefusesAClientPolicyAddedAfterwards(t *testing.T) {
	cfg := built(t, tls.NoClientCert)
	if _, err := Accept(cfg); err != nil {
		t.Fatalf("Accept of a built configuration: %v", err)
	}
	cfg.ClientAuth = tls.VerifyClientCertIfGiven
	var refused *tlsconfig.NotBuiltError
	if _, err := Accept(cfg); !errors.As(err, &refused) {
		t.Fatalf("Accept = %T(%v), want *tlsconfig.NotBuiltError", err, err)
	}
}

func TestAccept_ClonesAndHoldsTheHookToThePolicy(t *testing.T) {
	answer := &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.RequireAnyClientCert}
	cfg := built(t, tls.RequireAndVerifyClientCert)
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return answer, nil }

	got, err := Accept(cfg)
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	if got == cfg {
		t.Fatal("Accept returned the caller's own configuration, want a clone")
	}
	if got.ClientAuth != cfg.ClientAuth || got.ClientCAs != cfg.ClientCAs {
		t.Fatal("Accept changed the client-certificate policy")
	}
	own, err := got.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient: %v", err)
	}
	if own.MinVersion != tls.VersionTLS13 || !own.SessionTicketsDisabled ||
		!slices.Equal(own.CurvePreferences, cfg.CurvePreferences) {
		t.Fatalf("the hook's answer does not meet the policy: %+v", own)
	}
	if own.ClientAuth != tls.RequireAnyClientCert {
		t.Fatalf("the hook's client-certificate policy became %v", own.ClientAuth)
	}
	if answer.MinVersion != tls.VersionTLS12 {
		t.Fatal("the hook's own configuration was changed")
	}
}
