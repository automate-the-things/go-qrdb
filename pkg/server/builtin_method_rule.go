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

package server

import (
	"github.com/jeremyhahn/go-qrdb/internal/builtinmethod"
	"github.com/jeremyhahn/go-qrdb/internal/builtinrule"
)

// The server installs the built-in method rule classification
// (internal/builtinmethod) for every check that refuses such a rule outside
// pkg/server and pkg/api/mcp: the node's sealed-window listener
// (sdk/go/node), which links this package. The classification reads the
// built-in protobuf descriptor and the public-verb table, which live beneath
// pkg/api; installing it from here keeps them out of a lean standalone
// embedder's import graph (#2632).
func init() {
	builtinrule.Refusal = builtinmethod.RuleRefusal
}
