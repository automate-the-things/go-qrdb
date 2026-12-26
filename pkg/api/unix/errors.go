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

package unix

// StartError is returned when the Unix domain socket gRPC server fails
// to start listening on the configured socket path.
type StartError struct {
	SocketPath string
	Err        error
}

// Error returns a human-readable description.
func (e *StartError) Error() string {
	return "unix: server failed to start on " + e.SocketPath + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *StartError) Unwrap() error {
	return e.Err
}

// MkdirError is returned when the server cannot create the parent
// directory for the socket path.
type MkdirError struct {
	Dir string
	Err error
}

// Error returns a human-readable description.
func (e *MkdirError) Error() string {
	return "unix: failed to create socket directory " + e.Dir + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *MkdirError) Unwrap() error {
	return e.Err
}

// TLSNotConfiguredError is returned by Start when no TLS configuration was
// supplied via WithTLS. The Unix transport is TLS-only — the mTLS client
// certificate is the identity the auth middleware authenticates against — so
// Start fails closed rather than bind an unauthenticated plaintext listener.
// The orchestrator (pkg/server) auto-provisions a certificate from the node's
// CeremonyCA, so a normal deployment supplies a config and never triggers this.
type TLSNotConfiguredError struct{}

// Error returns a human-readable description.
func (e *TLSNotConfiguredError) Error() string {
	return "unix: no TLS configured; the Unix transport is TLS-only, call WithTLS with a TLS 1.3+ config"
}

// WeakTLSVersionError is returned by Start when WithTLS was given a
// *tls.Config whose MinVersion is explicitly set below TLS 1.3. The Unix
// transport requires TLS 1.3, the minimum version this codebase supports for
// the client-certificate identity model the auth middleware relies on.
type WeakTLSVersionError struct {
	MinVersion uint16
}

// Error returns a human-readable description.
func (e *WeakTLSVersionError) Error() string {
	return "unix: TLS MinVersion " + tlsVersionName(e.MinVersion) + " is below the required TLS 1.3"
}
