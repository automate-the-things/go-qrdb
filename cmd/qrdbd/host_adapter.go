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
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	raftbackend "github.com/jeremyhahn/go-qrdb/pkg/backend/raft"
)

// Re-export the types from pkg/backend/raft under the package-main aliases
// that the rest of start.go uses. This keeps the daemon-internal callers
// unchanged while making HostAdapter and BootstrapAdapter available to
// external embedders through the exported pkg/backend/raft package.

// quicraftHost is the subset of *quicraft.Host methods that hostAdapter
// delegates to. Kept here as a local alias so existing unit tests in this
// package continue to compile without change.
type quicraftHost = raftbackend.QuicraftHost

// hostAdapter wraps a quicraft.Host to satisfy service.Host. It delegates
// all behaviour to pkg/backend/raft.HostAdapter.
type hostAdapter = raftbackend.HostAdapter

// newHostAdapter creates a hostAdapter backed by the given quicraft.Host.
func newHostAdapter(h *quicraft.Host, opts ...raftbackend.Option) *hostAdapter {
	return raftbackend.New(h, opts...)
}

// bootstrapHostAdapter wraps hostAdapter and redirects SyncRead to
// StaleRead. Delegates to pkg/backend/raft.BootstrapAdapter.
type bootstrapHostAdapter = raftbackend.BootstrapAdapter

// newBootstrapHostAdapter creates a bootstrapHostAdapter from a hostAdapter.
// Used during auth bootstrap before the Raft ReadIndex pipeline is warmed up.
func newBootstrapHostAdapter(a *hostAdapter) *bootstrapHostAdapter {
	return raftbackend.NewBootstrapAdapter(a)
}
