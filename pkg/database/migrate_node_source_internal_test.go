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

package database

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// A committed roll-forward adopts the staging root key over every source a
// migration starts from -- a system-barrier wrapped key among them -- and
// never over a key already under the journal's target.
func TestMigrationSourceStrategy(t *testing.T) {
	j := &seal.MigrationJournal{SourceStrategy: seal.StrategySystemBarrier, TargetStrategy: seal.StrategyPassphrase}
	for _, tc := range []struct {
		persisted seal.StrategyID
		want      bool
	}{
		{"", true},
		{seal.StrategyNone, true},
		{seal.StrategySystemBarrier, true},
		{seal.StrategyPassphrase, false},
		{seal.StrategyShamir, false},
	} {
		if got := migrationSourceStrategy(tc.persisted, j); got != tc.want {
			t.Errorf("migrationSourceStrategy(%q) = %v; want %v", tc.persisted, got, tc.want)
		}
	}
}
