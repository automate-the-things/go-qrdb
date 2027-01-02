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

package transport

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"slices"
)

// CAFileReadError is returned when a CA certificate file cannot be read.
type CAFileReadError struct {
	Path string
	Err  error
}

// Error returns a human-readable description.
func (e *CAFileReadError) Error() string {
	return "transport: failed to read CA file " + e.Path + ": " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *CAFileReadError) Unwrap() error {
	return e.Err
}

// CAParseError is returned when no CA certificate can be parsed from the
// PEM data in a CA file.
type CAParseError struct {
	Path string
}

// Error returns a human-readable description.
func (e *CAParseError) Error() string {
	return "transport: failed to parse CA certificate from " + e.Path
}

// CertificateLoadError is returned when a client TLS certificate and key
// pair cannot be loaded.
type CertificateLoadError struct {
	Err error
}

// Error returns a human-readable description.
func (e *CertificateLoadError) Error() string {
	return "transport: failed to load client certificate: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *CertificateLoadError) Unwrap() error {
	return e.Err
}

// TLSBuildOptions configures BuildTLSConfig. The zero value disables TLS.
type TLSBuildOptions struct {
	// Custom is a pre-built tls.Config that takes precedence over all
	// file-based fields. BuildTLSConfig returns a clone of it, never
	// the caller's own pointer, with ServerName set, the ALPN protocols
	// appended and/or GetClientCertificate applied over a lone static
	// certificate -- see BuildTLSConfig's own doc comment for why the
	// latter matters.
	Custom *tls.Config

	// Enabled controls whether a file-based configuration is built when
	// Custom is nil. When false, BuildTLSConfig returns a nil config so
	// callers can fall back to plaintext transports.
	Enabled bool

	// CAFile is the path to a PEM-encoded CA bundle used for server
	// certificate verification. Optional; when empty the host root pool
	// is used.
	CAFile string

	// CertFile is the path to a PEM-encoded client certificate for mTLS.
	// It is only loaded when KeyFile is also set.
	CertFile string

	// KeyFile is the path to the PEM-encoded private key for CertFile.
	// It is only loaded when CertFile is also set.
	KeyFile string

	// ServerName is the name sent as SNI and checked against the server's
	// certificate. It overrides the ServerName of a Custom config. When
	// empty, a Custom config keeps its own and otherwise the transport
	// uses the host it dials.
	ServerName string

	// NextProtos lists ALPN protocols the connection must advertise
	// (e.g. "qrdb-quic/3" for the QUIC transport). Protocols already
	// present in a Custom config are not duplicated.
	NextProtos []string
}

// BuildTLSConfig constructs a client *tls.Config shared by all SDK
// transports. Precedence: a Custom config wins over the file-based
// fields; when Custom is nil and Enabled is false the result is nil.
// File-based configs enforce TLS 1.3 as the minimum version. All
// failures are returned as *TLSError wrapping a typed cause
// (*CAFileReadError, *CAParseError, or *CertificateLoadError).
//
// A Custom config carrying exactly one static Certificates entry, and no
// GetClientCertificate of its own, has that one certificate wrapped in a
// GetClientCertificate hook too -- the same fix applied to the file-based
// path below, and for the identical reason (go-qrdb#591's review,
// non-blocking 5): crypto/tls's default client-side selector for the
// static field only offers an entry whose issuer appears in the server's
// CertificateRequest.AcceptableCAs, silently sending none at all
// otherwise, which is exactly what a Key B leaf hits against a listener
// composed over pkg/clienttrust.Pool. A caller supplying its own
// GetClientCertificate, or more than one static certificate (an ambiguous
// case this function cannot resolve on the caller's behalf), gets no hook.
//
// The result never aliases Custom: it is always a Clone, with its own
// NextProtos backing array. A transport
// mutates the config it is handed (net/http appends "h2" to NextProtos
// when it attempts HTTP/2), and the caller's config may be shared with
// clients that cannot speak what such a mutation offers.
func BuildTLSConfig(opts TLSBuildOptions) (*tls.Config, error) {
	if opts.Custom != nil {
		cfg := opts.Custom.Clone()
		// Clone copies the NextProtos slice header, not its array: an
		// append to the clone's (below, or net/http's "h2") would write
		// into the caller's spare capacity.
		cfg.NextProtos = slices.Clone(cfg.NextProtos)
		needsALPN := len(opts.NextProtos) != 0
		needsClientCertFix := len(cfg.Certificates) == 1 && cfg.GetClientCertificate == nil
		if opts.ServerName != "" {
			cfg.ServerName = opts.ServerName
		}
		if needsALPN {
			cfg.NextProtos = mergeALPN(cfg.NextProtos, opts.NextProtos)
		}
		if needsClientCertFix {
			cert := cfg.Certificates[0]
			cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return &cert, nil
			}
		}
		return cfg, nil
	}

	if !opts.Enabled {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		ServerName: opts.ServerName,
		NextProtos: opts.NextProtos,
	}

	// Load CA certificate pool.
	if opts.CAFile != "" {
		pool, err := LoadCertPool(opts.CAFile)
		if err != nil {
			return nil, &TLSError{Err: err}
		}
		tlsCfg.RootCAs = pool
	}

	// Load client certificate for mTLS.
	//
	// GetClientCertificate, not Certificates, carries it: crypto/tls's
	// default getClientCertificate (handshake_client.go) only offers an
	// entry from Certificates whose issuer appears in the server's
	// CertificateRequest.AcceptableCAs, and silently sends NO certificate
	// at all otherwise -- never surfacing an error the caller could act
	// on. A server composed over pkg/clienttrust.Pool (go-qrdb#591's
	// review, B2) deliberately advertises only its static baseline there,
	// NEVER a tenant's own Key B CA, to keep the CertificateRequest message
	// under the TLS 64 KiB limit at scale; verification of a presented
	// certificate against the full widened pool happens out-of-band in
	// VerifyConnection, which the client cannot see from AcceptableCAs.
	// Unconditionally returning this cert is therefore correct, not merely
	// permissive: the one certificate a caller configured is the one it
	// means to present, on every server this SDK talks to.
	if opts.CertFile != "" && opts.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
		if err != nil {
			return nil, &TLSError{Err: &CertificateLoadError{Err: err}}
		}
		tlsCfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &cert, nil
		}
	}

	return tlsCfg, nil
}

// LoadCertPool reads a PEM-encoded CA bundle from caFile and returns it
// as an *x509.CertPool. It returns *CAFileReadError when the file cannot
// be read and *CAParseError when the file contains no parsable CA
// certificate.
func LoadCertPool(caFile string) (*x509.CertPool, error) {
	// #nosec G304 -- caFile is TLS configuration: it reaches here from a config
	// file, a CLI flag or an embedder's Options struct, never from a request.
	// A CA bundle path IS the operator's to choose; constraining it to a root
	// would break the ordinary case of a system trust store outside the data
	// directory.
	pemData, err := os.ReadFile(caFile)
	if err != nil {
		return nil, &CAFileReadError{Path: caFile, Err: err}
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		return nil, &CAParseError{Path: caFile}
	}
	return pool, nil
}

// mergeALPN appends each required ALPN protocol to protos unless it is
// already present, preserving the existing order.
func mergeALPN(protos, required []string) []string {
	for _, want := range required {
		present := false
		for _, p := range protos {
			if p == want {
				present = true
				break
			}
		}
		if !present {
			protos = append(protos, want)
		}
	}
	return protos
}
