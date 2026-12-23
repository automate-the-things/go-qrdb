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

// Package tlsconfig builds the TLS configurations of go-qrdb (SPEC row
// tls13-only). A caller cannot pass in a protocol version, a session ticket
// policy or a key-exchange list; the package sets them:
//
//   - the floor is TLS 1.3 and there is no ceiling;
//   - a server that asks for a client certificate issues no session ticket,
//     and a client keeps no session cache, so a peer whose certificate is
//     checked is checked on every connection;
//   - the hybrid post-quantum key exchanges are offered first;
//   - a QUIC endpoint accepts and sends no early data.
//
// Embedders import it as github.com/jeremyhahn/go-qrdb/sdk/go/tlsconfig.
package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"slices"

	"github.com/quic-go/quic-go"
)

// ServerOptions is what a caller chooses for a listener.
type ServerOptions struct {
	// Certificates are the listener's certificates. One of Certificates,
	// GetCertificate and GetConfigForClient is required.
	Certificates []tls.Certificate
	// GetCertificate chooses the certificate at each handshake.
	GetCertificate func(*tls.ClientHelloInfo) (*tls.Certificate, error)
	// GetConfigForClient chooses a configuration at each handshake. What it
	// returns is held to the same policy as the listener's own configuration.
	GetConfigForClient func(*tls.ClientHelloInfo) (*tls.Config, error)
	// ClientAuth is the client-certificate policy. The zero value asks for no
	// client certificate.
	ClientAuth tls.ClientAuthType
	// ClientCAs is the pool a client certificate is verified against. It is
	// required by the policies that verify one: crypto/tls would otherwise
	// accept any certificate the system roots vouch for.
	ClientCAs *x509.CertPool
	// NextProtos are the ALPN protocol names, in order of preference.
	NextProtos []string
	// VerifyPeerCertificate is the caller's own check of the peer's chain.
	VerifyPeerCertificate func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error
	// VerifyConnection is the caller's own check of the connection.
	VerifyConnection func(tls.ConnectionState) error
}

// ClientOptions is what a caller chooses for a dialler.
type ClientOptions struct {
	// RootCAs verifies the server. Nil means the system trust store.
	RootCAs *x509.CertPool
	// ServerName overrides the name the server certificate is checked for.
	ServerName string
	// Certificate is the client certificate. It is presented whenever the
	// server asks for one, whether or not the server names its issuer.
	Certificate *tls.Certificate
	// GetClientCertificate chooses the client certificate at each handshake.
	// It excludes Certificate. Returning no certificate fails the handshake.
	GetClientCertificate func(*tls.CertificateRequestInfo) (*tls.Certificate, error)
	// NextProtos are the ALPN protocol names, in order of preference.
	NextProtos []string
	// VerifyPeerCertificate is the caller's own check of the peer's chain.
	VerifyPeerCertificate func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error
	// VerifyConnection is the caller's own check of the connection.
	VerifyConnection func(tls.ConnectionState) error
	// SkipChainVerification leaves the server's identity to the caller's own
	// check, for a pinned key. It is refused when there is no such check.
	SkipChainVerification bool
}

// QUICOptions describes a QUIC endpoint. An endpoint that both listens and
// dials sets Server and Client; at least one is required.
type QUICOptions struct {
	// Server is the listening role.
	Server *ServerOptions
	// Client is the dialling role.
	Client *ClientOptions
	// Transport holds the QUIC limits and timeouts. Nil means quic-go's
	// defaults. One that allows 0-RTT is refused.
	Transport *quic.Config
}

// QUICEndpoint is the configuration of a QUIC endpoint. Server or Client is
// nil when its options were.
type QUICEndpoint struct {
	// Server is the TLS configuration to listen with.
	Server *tls.Config
	// Client is the TLS configuration to dial with.
	Client *tls.Config
	// Transport is the QUIC configuration of both roles.
	Transport *quic.Config
}

// Server builds the TLS configuration of a listener.
func Server(opts ServerOptions) (*tls.Config, error) {
	if len(opts.Certificates) == 0 && opts.GetCertificate == nil && opts.GetConfigForClient == nil {
		return nil, &OptionError{Option: "Certificates", Reason: "a server needs a certificate"}
	}
	if opts.ClientAuth >= tls.VerifyClientCertIfGiven && opts.ClientCAs == nil {
		return nil, &OptionError{Option: "ClientCAs", Reason: "required by a policy that verifies client certificates"}
	}
	cfg := &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          slices.Clone(opts.Certificates),
		GetCertificate:        opts.GetCertificate,
		ClientAuth:            opts.ClientAuth,
		ClientCAs:             opts.ClientCAs,
		NextProtos:            slices.Clone(opts.NextProtos),
		VerifyPeerCertificate: opts.VerifyPeerCertificate,
		VerifyConnection:      opts.VerifyConnection,
	}
	applyServerPolicy(cfg)
	if choose := opts.GetConfigForClient; choose != nil {
		cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			got, err := choose(hello)
			if err != nil || got == nil || meetsServerPolicy(got) {
				return got, err
			}
			// A clone: the hook may hand one shared configuration to
			// several listeners.
			own := got.Clone()
			applyServerPolicy(own)
			return own, nil
		}
	}
	return cfg, nil
}

// Client builds the TLS configuration of a dialler.
func Client(opts ClientOptions) (*tls.Config, error) {
	if opts.SkipChainVerification && opts.VerifyPeerCertificate == nil && opts.VerifyConnection == nil {
		return nil, &OptionError{Option: "SkipChainVerification", Reason: "needs VerifyPeerCertificate or VerifyConnection"}
	}
	present := opts.GetClientCertificate
	if opts.Certificate != nil {
		if present != nil {
			return nil, &OptionError{Option: "Certificate", Reason: "excludes GetClientCertificate"}
		}
		if len(opts.Certificate.Certificate) == 0 {
			return nil, &OptionError{Option: "Certificate", Reason: "holds no certificate"}
		}
		cert := *opts.Certificate
		present = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil }
	}
	cfg := &tls.Config{
		MinVersion:            tls.VersionTLS13,
		CurvePreferences:      groups(),
		RootCAs:               opts.RootCAs,
		ServerName:            opts.ServerName,
		NextProtos:            slices.Clone(opts.NextProtos),
		VerifyPeerCertificate: opts.VerifyPeerCertificate,
		VerifyConnection:      opts.VerifyConnection,
	}
	if opts.SkipChainVerification {
		cfg.InsecureSkipVerify = true
	}
	if present != nil {
		// The hook, not Certificates: crypto/tls silently sends nothing from
		// Certificates when the server does not name the issuer.
		cfg.GetClientCertificate = func(info *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := present(info)
			if err != nil {
				return nil, err
			}
			if cert == nil || len(cert.Certificate) == 0 {
				return nil, &NoClientCertificateError{}
			}
			return cert, nil
		}
	}
	return cfg, nil
}

// QUIC builds the configurations of a QUIC endpoint. Each role needs an ALPN
// protocol name, as QUIC does.
func QUIC(opts QUICOptions) (*QUICEndpoint, error) {
	if opts.Server == nil && opts.Client == nil {
		return nil, &OptionError{Option: "Server", Reason: "a QUIC endpoint needs a server or a client role"}
	}
	out := &QUICEndpoint{Transport: &quic.Config{}}
	if opts.Transport != nil {
		if opts.Transport.Allow0RTT {
			return nil, &OptionError{Option: "Transport.Allow0RTT", Reason: "early data can be replayed and is never allowed"}
		}
		out.Transport = opts.Transport.Clone()
	}
	if opts.Server != nil {
		if len(opts.Server.NextProtos) == 0 {
			return nil, &OptionError{Option: "Server.NextProtos", Reason: "QUIC needs a protocol name"}
		}
		cfg, err := Server(*opts.Server)
		if err != nil {
			return nil, err
		}
		out.Server = cfg
	}
	if opts.Client != nil {
		if len(opts.Client.NextProtos) == 0 {
			return nil, &OptionError{Option: "Client.NextProtos", Reason: "QUIC needs a protocol name"}
		}
		cfg, err := Client(*opts.Client)
		if err != nil {
			return nil, err
		}
		out.Client = cfg
	}
	return out, nil
}

// applyServerPolicy sets what no caller chooses.
func applyServerPolicy(cfg *tls.Config) {
	cfg.MinVersion = tls.VersionTLS13
	cfg.MaxVersion = 0
	cfg.CurvePreferences = groups()
	if cfg.ClientAuth != tls.NoClientCert {
		cfg.SessionTicketsDisabled = true
	}
}

// meetsServerPolicy reports whether applyServerPolicy would change nothing.
func meetsServerPolicy(cfg *tls.Config) bool {
	return cfg.MinVersion == tls.VersionTLS13 && cfg.MaxVersion == 0 &&
		slices.Equal(cfg.CurvePreferences, groups()) &&
		(cfg.ClientAuth == tls.NoClientCert || cfg.SessionTicketsDisabled)
}
