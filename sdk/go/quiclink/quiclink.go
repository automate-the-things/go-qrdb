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

// Package quiclink re-exports go-qrdb's QUIC link, so an embedder runs its own
// protocols with another party over one UDP socket that listens and dials,
// with mutual certificates and its own say on each peer. All types and
// functions are aliases; there is no logic in this file.
//
// See github.com/jeremyhahn/go-qrdb/pkg/quiclink for the canonical
// documentation. The TLS configuration comes from
// github.com/jeremyhahn/go-qrdb/sdk/go/tlsconfig.
package quiclink

import quiclink "github.com/jeremyhahn/go-qrdb/pkg/quiclink"

// Config configures an Endpoint.
type Config = quiclink.Config

// Endpoint listens and dials on one UDP socket.
type Endpoint = quiclink.Endpoint

// Peer is one connection to another party.
type Peer = quiclink.Peer

// DatagramHandler takes one datagram of a peer.
type DatagramHandler = quiclink.DatagramHandler

// Stream is one bidirectional stream of a Peer.
type Stream = quiclink.Stream

// StreamHandler serves one stream the peer opened.
type StreamHandler = quiclink.StreamHandler

// ConfigError reports a configuration New refuses.
type ConfigError = quiclink.ConfigError

// DatagramTooLargeError reports a datagram larger than the connection carries.
type DatagramTooLargeError = quiclink.DatagramTooLargeError

// EndpointClosedError reports a call on an endpoint that was closed.
type EndpointClosedError = quiclink.EndpointClosedError

// PeerRefusedError reports a connection one end refused.
type PeerRefusedError = quiclink.PeerRefusedError

// PeerUnreachableError reports a dial that made no connection.
type PeerUnreachableError = quiclink.PeerUnreachableError

// UnknownProtocolError reports a stream whose protocol the far end does not
// serve.
type UnknownProtocolError = quiclink.UnknownProtocolError

// New returns an endpoint on the socket of its configuration.
var New = quiclink.New
