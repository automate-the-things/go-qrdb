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

package grpc

import (
	"net"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestL4Relay_GRPC_DirectConnKeepsTCPUserTimeout pins that a connection served
// here, on a server with a relay, keeps the TCP_USER_TIMEOUT grpc-go sets on
// the *net.TCPConn it accepts.
func TestL4Relay_GRPC_DirectConnKeepsTCPUserTimeout(t *testing.T) {
	issue, pool := l4RelayCA(t)
	node := startL4RelayNode(t, issue("node-1"), pool, l4RelayDecision{Local: true})
	client := newL4RelayClient(t, node.grpc.Addr(), issue("client"), pool)
	client.open(t)
	assert.Equal(t, client.addr(), (<-node.echo.peers).Addr.String())
	assert.EqualValues(t, 1, node.handshakes.Load())

	_, port, err := net.SplitHostPort(node.grpc.Addr())
	require.NoError(t, err)
	n, err := strconv.Atoi(port)
	require.NoError(t, err)
	assert.Equal(t, 20000, serverSideTCPUserTimeout(t, n))
}
