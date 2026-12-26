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

package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
)

func TestAdvertisedAPIEndpoints_ExplicitAdvertiseHostWins(t *testing.T) {
	f := &startFlags{
		advertiseHost: "10.0.0.9",
		raftAddress:   "10.0.0.2:63001",
		enableREST:    true,
		adminPort:     63002,
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	require.Len(t, endpoints, 1)
	assert.Equal(t, "10.0.0.9:63002", endpoints[cluster.APIProtocolREST])
}

func TestAdvertisedAPIEndpoints_FallsBackToRaftAddressHost(t *testing.T) {
	f := &startFlags{
		advertiseHost: "",
		raftAddress:   "10.0.0.2:63001",
		enableREST:    true,
		adminPort:     63002,
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	require.Len(t, endpoints, 1)
	assert.Equal(t, "10.0.0.2:63002", endpoints[cluster.APIProtocolREST])
}

func TestAdvertisedAPIEndpoints_OnlyEnabledProtocolsIncluded(t *testing.T) {
	f := &startFlags{
		advertiseHost: "10.0.0.2",
		enableREST:    true,
		adminPort:     63002,
		enableGRPC:    false,
		grpcPort:      63003,
		enableQUIC:    true,
		quicPort:      63004,
		enableMCP:     false,
		mcpPort:       63005,
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	require.Len(t, endpoints, 2)
	assert.Equal(t, "10.0.0.2:63002", endpoints[cluster.APIProtocolREST])
	assert.Equal(t, "10.0.0.2:63004", endpoints[cluster.APIProtocolQUIC])
	_, hasGRPC := endpoints[cluster.APIProtocolGRPC]
	assert.False(t, hasGRPC)
	_, hasMCP := endpoints[cluster.APIProtocolMCP]
	assert.False(t, hasMCP)
}

func TestAdvertisedAPIEndpoints_EnabledProtocolZeroPortOmitted(t *testing.T) {
	f := &startFlags{
		advertiseHost: "10.0.0.2",
		enableREST:    true,
		adminPort:     63002,
		enableGRPC:    true,
		grpcPort:      0,
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	require.Len(t, endpoints, 1)
	assert.Equal(t, "10.0.0.2:63002", endpoints[cluster.APIProtocolREST])
	_, hasGRPC := endpoints[cluster.APIProtocolGRPC]
	assert.False(t, hasGRPC)
}

func TestAdvertisedAPIEndpoints_WildcardRaftHostNoAdvertiseHost(t *testing.T) {
	f := &startFlags{
		advertiseHost: "",
		raftAddress:   "0.0.0.0:63001",
		enableREST:    true,
		adminPort:     63002,
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	assert.Nil(t, endpoints)
}

func TestAdvertisedAPIEndpoints_AllProtocolsDisabled(t *testing.T) {
	f := &startFlags{
		advertiseHost: "10.0.0.2",
		raftAddress:   "10.0.0.2:63001",
	}
	endpoints, err := advertisedAPIEndpoints(f)
	require.NoError(t, err)
	assert.Nil(t, endpoints)
}
