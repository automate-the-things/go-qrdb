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
