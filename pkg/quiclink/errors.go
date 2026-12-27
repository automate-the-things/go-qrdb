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

package quiclink

import "fmt"

// ConfigError reports a configuration New refuses, or a Dial on an endpoint
// that was given no dialling role.
type ConfigError struct {
	// Field names the refused field of Config.
	Field string
	// Reason says why it is refused.
	Reason string
}

// Error implements error.
func (e *ConfigError) Error() string {
	return "quiclink: Config." + e.Field + ": " + e.Reason
}

// EndpointClosedError reports a call on an endpoint that was closed. It is
// also the cause of the context of every peer the closing endpoint held.
type EndpointClosedError struct{}

// Error implements error.
func (e *EndpointClosedError) Error() string {
	return "quiclink: the endpoint is closed"
}

// PeerUnreachableError reports a dial that made no connection.
type PeerUnreachableError struct {
	// Addr is the address that was dialled.
	Addr string
	// Err is what ended the attempt: the end of the caller's context, or the
	// error of the handshake.
	Err error
}

// Error implements error.
func (e *PeerUnreachableError) Error() string {
	return "quiclink: " + e.Addr + " is unreachable: " + e.Err.Error()
}

// Unwrap returns what ended the attempt.
func (e *PeerUnreachableError) Unwrap() error { return e.Err }

// PeerRefusedError reports a connection one end refused: its Config.Authorize
// returned an error, it closed the peer with Peer.Close, or it did not accept
// the other's certificate.
type PeerRefusedError struct {
	// Addr is the address of the other end.
	Addr string
	// Remote is true when the other end refused this one.
	Remote bool
	// Err is why. The other end is not told the reason, so with Remote it is
	// the error the connection ended with. It is nil after Peer.Close.
	Err error
}

// Error implements error.
func (e *PeerRefusedError) Error() string {
	msg := "quiclink: refused peer " + e.Addr
	if e.Remote {
		msg = "quiclink: refused by peer " + e.Addr
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the reason, or nil.
func (e *PeerRefusedError) Unwrap() error { return e.Err }

// DatagramTooLargeError reports a datagram larger than the connection carries.
// Nothing of it was sent.
type DatagramTooLargeError struct {
	// Size is the size of the datagram in bytes.
	Size int
	// Max is the largest size the connection carried when it was refused. It
	// follows the path to the peer and may change while the connection is open.
	Max int
}

// Error implements error.
func (e *DatagramTooLargeError) Error() string {
	return fmt.Sprintf("quiclink: datagram of %d bytes, the connection carries %d", e.Size, e.Max)
}
