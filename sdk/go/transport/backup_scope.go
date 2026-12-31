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

package transport

import "context"

// RequireBackupScope refuses a backup create or restore that selects
// tenants or databases, before anything is sent, unless the server reports
// BackupScope. A server older than the selection drops it and captures or
// restores the whole node, so a scoped request it cannot honour fails with
// *CapabilityUnsupportedError instead (go-qrdb#1777). A capabilities probe
// that fails refuses too: the selection cannot be confirmed. An unscoped
// request passes without a probe.
func RequireBackupScope(ctx context.Context, probe func(context.Context) (*CapabilitiesResponse, error), op string, tenants, databases []string) error {
	if len(tenants) == 0 && len(databases) == 0 {
		return nil
	}
	caps, err := probe(ctx)
	if err != nil {
		return &CapabilityUnsupportedError{Message: op + " selects tenants or databases and the server's capabilities could not be read (" +
			err.Error() + "): it may ignore the selection and work on the whole node"}
	}
	if caps == nil || !caps.BackupScope {
		return &CapabilityUnsupportedError{Message: op + " selects tenants or databases and the server does not report backupScope: " +
			"it would ignore the selection and work on the whole node; upgrade the server"}
	}
	return nil
}
