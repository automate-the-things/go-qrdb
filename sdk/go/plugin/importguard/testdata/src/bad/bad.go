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

// Package bad is a plugin that reaches past the contract.
package bad

import (
	_ "github.com/jeremyhahn/go-qrdb/pkg/server" // want `a plugin may not import github.com/jeremyhahn/go-qrdb/pkg/server: `
	_ "github.com/jeremyhahn/go-qrdb/sdk/go/plugin"

	embedded "github.com/jeremyhahn/go-qrdb/sdk/go/node" // want `a plugin may not import github.com/jeremyhahn/go-qrdb/sdk/go/node: `
)

var _ embedded.Node
