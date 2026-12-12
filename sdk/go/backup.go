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

package sdk

import "github.com/jeremyhahn/go-qrdb/sdk/go/transport"

// Backup returns a BackupClient for backup and restore operations. Returns
// nil when the active transport does not implement transport.BackupClient;
// callers should nil-check the result and fall back appropriately (see
// Client.UserAuthFactors for the established pattern).
func (c *Client) Backup() transport.BackupClient {
	if bc, ok := c.transport.(transport.BackupClient); ok {
		return bc
	}
	return nil
}

// TenantTransfer returns the tenant export and import client, or nil when
// the underlying transport has none. Every built-in transport implements it.
func (c *Client) TenantTransfer() transport.TenantTransferClient {
	if tc, ok := c.transport.(transport.TenantTransferClient); ok {
		return tc
	}
	return nil
}
