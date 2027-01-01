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

// Package certreload re-exports go-qrdb's certificate reloader, so an embedder
// replaces the certificate of a running listener or QUIC link without losing
// a connection. The types are aliases, and New calls the canonical one.
//
// See github.com/jeremyhahn/go-qrdb/pkg/certreload for the canonical
// documentation. The reloader's GetCertificate and GetClientCertificate go
// into the options of github.com/jeremyhahn/go-qrdb/sdk/go/tlsconfig.
package certreload

import (
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/certreload"
)

// Reloader holds the current certificate of a pair of files.
type Reloader = certreload.Reloader

// Error reports a certificate that could not be loaded or watched.
type Error = certreload.Error

// New loads the certificate of certPath and keyPath and watches their files. A
// nil logger means slog.Default. The caller must call Stop to release the
// watcher.
func New(certPath, keyPath string, logger *slog.Logger) (*Reloader, error) {
	return certreload.New(certPath, keyPath, logger)
}
