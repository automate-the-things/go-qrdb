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

// Package transport defines the transport abstraction layer for the QRDB
// SDK. Transports implement the communication mechanism between the SDK
// client and the QRDB server, supporting REST (HTTP/2), gRPC, and
// embedded (in-process) modes.
package transport

import (
	"context"
	"crypto/tls"
	"time"
)

// Transport is the interface that all SDK transports must implement.
// It provides connection lifecycle management and a generic request
// method for transport-agnostic RPC dispatch.
type Transport interface {
	// Connect establishes the transport connection. For network
	// transports this performs the initial handshake; for embedded
	// transports this is typically a no-op.
	Connect(ctx context.Context) error

	// Close shuts down the transport and releases all resources.
	Close() error

	// Healthy returns true if the transport connection is active
	// and capable of serving requests.
	Healthy(ctx context.Context) bool

	// Request performs a generic RPC call using the given method name.
	// The req and resp parameters are transport-specific; network
	// transports serialize them while embedded transports pass them
	// directly. This method is primarily used for extensibility;
	// callers should prefer the typed KVClient and AdminClient
	// interfaces.
	Request(ctx context.Context, method string, req, resp any) error
}

// Config holds transport configuration. All transports share this
// common configuration structure.
type Config struct {
	// Address is the server address (e.g., "https://localhost:63002").
	Address string

	// TLSEnabled enables TLS for the transport connection.
	TLSEnabled bool

	// TLSCertFile is the path to the client TLS certificate for mTLS.
	TLSCertFile string

	// TLSKeyFile is the path to the client TLS private key for mTLS.
	TLSKeyFile string

	// TLSCAFile is the path to the CA certificate file for server
	// verification.
	TLSCAFile string

	// TLSConfig is a custom tls.Config that overrides the file-based
	// TLS configuration when set.
	TLSConfig *tls.Config

	// TLSServerName is the full host name the client sends as the TLS
	// server name (SNI) and checks the server's certificate against. When
	// empty, the host of Address is used, or TLSConfig's own ServerName.
	TLSServerName string

	// Timeout is the default timeout for individual requests. When
	// zero, a default of 30 seconds is used.
	Timeout time.Duration
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Timeout: 30 * time.Second,
	}
}

// Validate checks the configuration for consistency and returns an error
// if the configuration is invalid.
func (c *Config) Validate() error {
	if c.Address == "" && c.TLSConfig == nil {
		return &ConfigError{Field: "Address", Reason: "address is required for network transports"}
	}
	if c.TLSEnabled && c.TLSConfig == nil && c.TLSCAFile == "" {
		return &ConfigError{Field: "TLSCAFile", Reason: "CA file is required when TLS is enabled without custom TLSConfig"}
	}
	if c.TLSCertFile != "" && c.TLSKeyFile == "" {
		return &ConfigError{Field: "TLSKeyFile", Reason: "key file is required when cert file is specified"}
	}
	if c.TLSKeyFile != "" && c.TLSCertFile == "" {
		return &ConfigError{Field: "TLSCertFile", Reason: "cert file is required when key file is specified"}
	}
	return nil
}

// Option configures a transport Config using the functional options pattern.
type Option func(*Config)

// WithAddress sets the server address.
func WithAddress(addr string) Option {
	return func(c *Config) {
		c.Address = addr
	}
}

// WithTLS enables TLS and sets the certificate, key, and CA file paths.
// Providing cert and key files enables mutual TLS (mTLS).
func WithTLS(certFile, keyFile, caFile string) Option {
	return func(c *Config) {
		c.TLSEnabled = true
		c.TLSCertFile = certFile
		c.TLSKeyFile = keyFile
		c.TLSCAFile = caFile
	}
}

// WithMTLS enables mutual TLS with the given client certificate, key,
// and CA certificate file paths.
func WithMTLS(certFile, keyFile, caFile string) Option {
	return func(c *Config) {
		c.TLSEnabled = true
		c.TLSCertFile = certFile
		c.TLSKeyFile = keyFile
		c.TLSCAFile = caFile
	}
}

// WithTLSConfig sets a custom tls.Config that overrides file-based TLS
// configuration.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *Config) {
		c.TLSEnabled = true
		c.TLSConfig = cfg
	}
}

// WithTLSServerName enables TLS and sets the server name: the full host name
// the client sends as SNI, and the one it checks the server's certificate
// against. Use it when the address dialed is not the name to be served under,
// for example a tenant's own name reached through a node's IP address. It
// takes precedence over the ServerName of a config set by WithTLSConfig; an
// empty name leaves the default, the host of the address.
//
// The name selects no trust: a CA file (WithTLS, WithMTLS) or a custom config
// (WithTLSConfig) is still required.
func WithTLSServerName(name string) Option {
	return func(c *Config) {
		c.TLSServerName = name
		if name != "" {
			c.TLSEnabled = true
		}
	}
}

// WithTimeout sets the request timeout.
func WithTimeout(d time.Duration) Option {
	return func(c *Config) {
		c.Timeout = d
	}
}

// ApplyOptions applies the given options to the default configuration
// and returns the resulting Config.
func ApplyOptions(opts ...Option) *Config {
	cfg := DefaultConfig()
	for _, opt := range opts {
		opt(cfg)
	}
	return cfg
}
