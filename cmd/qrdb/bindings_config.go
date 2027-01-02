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
	"sync/atomic"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

// ConfigInitializedResponse contains the server initialization status.
type ConfigInitializedResponse struct {
	Initialized bool `json:"initialized"`
}

// ConfigBinding provides server-level configuration queries to the
// Wails frontend. It checks whether the server has completed first-run
// setup by examining saved embedded config and connection state.
type ConfigBinding struct {
	logger             *sdk.ConcreteLogger
	server             *EmbeddedServerBinding
	conn               *ConnectionBinding
	sessionInitialized atomic.Bool
}

// NewConfigBinding creates a new ConfigBinding.
func NewConfigBinding(log *sdk.ConcreteLogger, server *EmbeddedServerBinding, conn *ConnectionBinding) *ConfigBinding {
	return &ConfigBinding{
		logger: log,
		server: server,
		conn:   conn,
	}
}

// Initialized returns whether the server has completed first-run setup.
// Returns true when initialization was completed in the current session,
// when a saved embedded config exists on disk, or when a remote
// connection is already active.
func (b *ConfigBinding) Initialized() *ConfigInitializedResponse {
	b.logger.Debug("Initialized called")

	if b.sessionInitialized.Load() {
		b.logger.Debug("Initialized: session initialized")
		return &ConfigInitializedResponse{Initialized: true}
	}

	if b.server != nil && b.server.HasSavedConfig() {
		b.logger.Debug("Initialized: has saved embedded config")
		return &ConfigInitializedResponse{Initialized: true}
	}

	if b.conn != nil && b.conn.IsConnected() {
		b.logger.Debug("Initialized: remote connection active")
		return &ConfigInitializedResponse{Initialized: true}
	}

	b.logger.Debug("Initialized: not initialized")
	return &ConfigInitializedResponse{Initialized: false}
}

// MarkInitialized marks the server as initialized for the current
// session. Called by SealBinding after successful setup.
func (b *ConfigBinding) MarkInitialized() {
	b.logger.Debug("MarkInitialized called")
	b.sessionInitialized.Store(true)
}

// IsEmbeddedAvailable reports whether the binary was compiled with
// embedded server support.
func (b *ConfigBinding) IsEmbeddedAvailable() bool {
	return IsEmbeddedAvailable()
}
