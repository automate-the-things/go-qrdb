// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
