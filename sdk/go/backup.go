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
