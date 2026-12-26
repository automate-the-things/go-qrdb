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

import (
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// The clustered node's default state machine is the MVCC store, which keeps
// revision history; an alternate type is judged by its descriptor.
func TestClusteredKeepsRevisionHistory(t *testing.T) {
	for smType, want := range map[string]bool{"": true, "pebble": true, "mvcc": true, "memory": false, "no-such-type": false} {
		cfg := &qrdbconfig.Config{}
		cfg.Raft.SMType = smType
		if got := clusteredKeepsRevisionHistory(cfg); got != want {
			t.Errorf("clusteredKeepsRevisionHistory(%q) = %v, want %v", smType, got, want)
		}
	}
}
