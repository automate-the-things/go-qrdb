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

package main

import "path/filepath"

// complianceAuditPath is the compliance audit trail file of a node whose data
// directory is dataDir: the one openComplianceAudit writes and a standalone
// backup captures.
func complianceAuditPath(dataDir string) string {
	return filepath.Join(dataDir, complianceAuditFile)
}
