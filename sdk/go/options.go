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

package sdk

import (
	"crypto/tls"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ClientOption configures the SDK client.
type ClientOption func(*clientOptions)

// clientOptions holds resolved SDK client configuration.
type clientOptions struct {
	transportOpts []transport.Option
}

// WithAddress sets the server address for the underlying transport.
func WithAddress(addr string) ClientOption {
	return func(o *clientOptions) {
		o.transportOpts = append(o.transportOpts, transport.WithAddress(addr))
	}
}

// WithTLS enables TLS with the specified certificate and key files.
func WithTLS(certFile, keyFile, caFile string) ClientOption {
	return func(o *clientOptions) {
		o.transportOpts = append(o.transportOpts, transport.WithTLS(certFile, keyFile, caFile))
	}
}

// WithTLSConfig sets a custom tls.Config on the underlying transport.
func WithTLSConfig(cfg *tls.Config) ClientOption {
	return func(o *clientOptions) {
		o.transportOpts = append(o.transportOpts, transport.WithTLSConfig(cfg))
	}
}

// WithTLSServerName enables TLS and sets the full host name the client sends as
// SNI and checks the server's certificate against, in place of the host of the
// address. See transport.WithTLSServerName.
func WithTLSServerName(name string) ClientOption {
	return func(o *clientOptions) {
		o.transportOpts = append(o.transportOpts, transport.WithTLSServerName(name))
	}
}

// WithTimeout sets the request timeout on the underlying transport.
func WithTimeout(d time.Duration) ClientOption {
	return func(o *clientOptions) {
		o.transportOpts = append(o.transportOpts, transport.WithTimeout(d))
	}
}
