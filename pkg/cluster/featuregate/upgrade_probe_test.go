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

//go:build qrdb_upgrade_probe

package featuregate

import "github.com/jeremyhahn/go-qrdb/pkg/feature"

// A qrdb_upgrade_probe build supports UpgradeProbe after every released
// feature (upgrade_probe.go), so TestSupported wants it last.
func init() {
	testTaggedFeatures = []feature.Feature{UpgradeProbe}
}
