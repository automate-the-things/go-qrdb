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

package node

// This helper carries no build constraint: its callers span the default and
// the +integration builds (authfactor_wiring_test.go is !integration,
// auth_method_vocabulary_test.go is unconstrained), and a helper's constraint
// must be a superset of every caller's.

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// newMemoryNodeCfg returns a *qrdbconfig.Config for an in-memory standalone
// node with all protocols disabled so no ports are bound. It mirrors the
// pattern used by newMemoryNodeWithUser in login_wiring_test.go.
func newMemoryNodeCfg(t *testing.T) *qrdbconfig.Config {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	// NOT disabled here: auth_method_vocabulary_test.go also builds its
	// config from this helper and is SPECIFICALLY about the authenticator
	// method vocabulary an AuthMiddleware carries, which needs one built.
	// newMemoryNodeWithServerOpts (authfactor_wiring_test.go), the other
	// caller, disables it itself at the call site instead.
	return cfg
}
