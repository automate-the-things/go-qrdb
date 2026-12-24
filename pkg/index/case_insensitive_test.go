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

package index_test

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/index/indextest"
)

// TestMemoryIndex_CaseFolding runs the case-sensitivity contract against the
// in-memory index MVCCEngine.handleIndexCreate can choose.
func TestMemoryIndex_CaseFolding(t *testing.T) {
	indextest.CaseFolding(t, func(_ *testing.T, cfg index.IndexConfig) index.Index {
		return index.NewMemoryIndexWithConfig(cfg.Name, cfg)
	})
}

// TestNewMemoryIndex_IsCaseSensitive is the polarity guard for the
// constructor that takes no config.
func TestNewMemoryIndex_IsCaseSensitive(t *testing.T) {
	indextest.IsCaseSensitive(t, index.NewMemoryIndex("by_name", false))
}
