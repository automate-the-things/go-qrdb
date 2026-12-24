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
