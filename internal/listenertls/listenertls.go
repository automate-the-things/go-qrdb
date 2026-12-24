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

// Package listenertls admits the TLS configuration of the REST, gRPC, MCP and
// Unix listeners. All four take a *tls.Config from their caller, and all four
// serve only one pkg/tlsconfig built (SPEC row tls13-only).
package listenertls

import (
	"crypto/tls"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// Accept returns the configuration a listener serves for cfg: a clone, whose
// GetConfigForClient hook, if any, answers only configurations that meet the
// constructor's policy. A cfg the constructor did not build is refused with a
// *tlsconfig.NotBuiltError; it is never raised to the policy.
//
// A tls.Config carries no mark of its origin that survives Clone, so what is
// compared is everything the constructor sets and no caller chooses. A cfg
// whose client-certificate policy was changed after it was built is refused
// unless the constructor would have built it that way.
func Accept(cfg *tls.Config) (*tls.Config, error) {
	want, err := tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates:       cfg.Certificates,
		GetCertificate:     cfg.GetCertificate,
		GetConfigForClient: cfg.GetConfigForClient,
		ClientAuth:         cfg.ClientAuth,
		ClientCAs:          cfg.ClientCAs,
	})
	if err != nil {
		return nil, &tlsconfig.NotBuiltError{Reason: err.Error()}
	}
	switch {
	case cfg.MinVersion != want.MinVersion || cfg.MaxVersion != want.MaxVersion:
		return nil, &tlsconfig.NotBuiltError{Reason: "its protocol versions are not the constructor's"}
	case !slices.Equal(cfg.CurvePreferences, want.CurvePreferences):
		return nil, &tlsconfig.NotBuiltError{Reason: "its key exchanges are not the constructor's"}
	case want.SessionTicketsDisabled && !cfg.SessionTicketsDisabled:
		return nil, &tlsconfig.NotBuiltError{Reason: "it asks for a client certificate and issues session tickets"}
	}
	return clienttrust.ReassertListenerTLS(cfg, func(*tls.Config) {}), nil
}
