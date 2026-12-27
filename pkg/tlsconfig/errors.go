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

package tlsconfig

// OptionError reports an option a builder refuses. No configuration is
// returned with it: an incomplete option is never filled in with a weaker
// choice.
type OptionError struct {
	// Option names the refused field.
	Option string
	// Reason says why it is refused.
	Reason string
}

// Error implements error.
func (e *OptionError) Error() string {
	return "tlsconfig: " + e.Option + ": " + e.Reason
}

// NoClientCertificateError reports a client whose GetClientCertificate hook
// returned no certificate and no error. The handshake fails: a client set up
// to present a certificate never answers a request for one with none.
type NoClientCertificateError struct{}

// NotBuiltError is returned by Start of a server that was given a TLS
// configuration this package did not build. The server does not repair it:
// build it with Server.
type NotBuiltError struct {
	// Reason says what the constructor would have built differently.
	Reason string
}

// Error implements error.
func (e *NotBuiltError) Error() string {
	return "tlsconfig: the TLS configuration was not built by the constructor: " + e.Reason
}

// Error implements error.
func (e *NoClientCertificateError) Error() string {
	return "tlsconfig: the client certificate hook returned no certificate"
}
