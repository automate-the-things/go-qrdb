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

// Package tlsconfig re-exports go-qrdb's TLS constructor, so an embedder builds
// the TLS configuration of a server, a client or a QUIC endpoint without a
// tls.Config literal of its own. All types and functions are aliases; there is
// no logic in this file.
//
// See github.com/jeremyhahn/go-qrdb/pkg/tlsconfig for the canonical
// documentation.
package tlsconfig

import tlsconfig "github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"

// ServerOptions is what a caller chooses for a listener.
type ServerOptions = tlsconfig.ServerOptions

// ClientOptions is what a caller chooses for a dialler.
type ClientOptions = tlsconfig.ClientOptions

// QUICOptions describes a QUIC endpoint.
type QUICOptions = tlsconfig.QUICOptions

// QUICEndpoint is the configuration of a QUIC endpoint.
type QUICEndpoint = tlsconfig.QUICEndpoint

// OptionError reports an option a builder refuses.
type OptionError = tlsconfig.OptionError

// NoClientCertificateError reports a client certificate hook that returned no
// certificate.
type NoClientCertificateError = tlsconfig.NoClientCertificateError

// NotBuiltError is returned by Start of a server given a TLS configuration
// that Server did not build.
type NotBuiltError = tlsconfig.NotBuiltError

// Server builds the TLS configuration of a listener.
var Server = tlsconfig.Server

// Client builds the TLS configuration of a dialler.
var Client = tlsconfig.Client

// QUIC builds the configurations of a QUIC endpoint.
var QUIC = tlsconfig.QUIC
