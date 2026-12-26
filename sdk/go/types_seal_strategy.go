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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/seal"

// ---------------------------------------------------------------------------
// Strategy registry
// ---------------------------------------------------------------------------

// StrategyFactory constructs a SealingStrategy on demand.
type StrategyFactory = seal.StrategyFactory

// NewDefaultStrategyRegistry creates a new default strategy registry.
var NewDefaultStrategyRegistry = seal.NewDefaultStrategyRegistry

// ---------------------------------------------------------------------------
// None strategy
// ---------------------------------------------------------------------------

// StrategyNone identifies the no-op (unsealed) sealing strategy.
const StrategyNone = seal.StrategyNone

// NewNoneStrategy creates a new no-op sealing strategy.
var NewNoneStrategy = seal.NewNoneStrategy
