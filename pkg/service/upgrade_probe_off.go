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

//go:build !qrdb_upgrade_probe

package service

// upgradeProbeCommand returns cmd unchanged outside qrdb_upgrade_probe
// builds: only the rolling-upgrade matrix's synthetic N+1 proposes
// protocol.OpUpgradeProbe (upgrade_probe.go).
func upgradeProbeCommand(_ Host, _ uint64, _ string, _, cmd []byte) ([]byte, error) {
	return cmd, nil
}
