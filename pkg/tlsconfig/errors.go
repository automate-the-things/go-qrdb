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
