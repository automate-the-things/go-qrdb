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

package cluster

import (
	"net"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/internal/rafttransport"
)

// CheckRaftTransportPort refuses port 0, in any spelling or left empty, in the
// address of a Raft transport. It is the one socket an embedder cannot
// pre-bind: go-quicraft binds it itself, and every peer dials the ADVERTISED
// address, so a kernel-assigned port would be advertised as ":0" and no peer
// could reach the replica (go-qrdb#374). field names the setting in the
// caller's vocabulary (a config key or a flag). An address that does not parse
// is left to the validation that owns it.
func CheckRaftTransportPort(field, addr string) error {
	if _, port, err := net.SplitHostPort(addr); err == nil && rafttransport.KernelPort(port) {
		return &RaftPortZeroError{Field: field, Address: addr}
	}
	return nil
}

// RaftPortZeroError is returned by CheckRaftTransportPort.
type RaftPortZeroError struct {
	// Field is the setting that named port 0.
	Field string
	// Address is the address it named.
	Address string
}

// Error returns a human-readable description.
func (e *RaftPortZeroError) Error() string {
	return "cluster: " + e.Field + " " + strconv.Quote(e.Address) +
		": port 0 is not supported for a multi-node Raft transport: go-quicraft binds the " +
		"socket itself and peers dial the advertised port; reserve a fixed port"
}
