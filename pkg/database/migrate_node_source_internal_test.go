// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
