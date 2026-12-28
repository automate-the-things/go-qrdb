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

package quic

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TenantProtectionReport is not served over this transport; it returns
// *transport.EmbeddedOnlyError without network I/O.
func (t *Transport) TenantProtectionReport(context.Context, string) (*transport.ProtectionReport, error) {
	return nil, transport.RefuseEmbeddedOnly("quic", "TenantProtectionReport")
}

// VolumePoolProtectionReport is not served over this transport; it returns
// *transport.EmbeddedOnlyError without network I/O.
func (t *Transport) VolumePoolProtectionReport(context.Context, string) (*transport.ProtectionReport, error) {
	return nil, transport.RefuseEmbeddedOnly("quic", "VolumePoolProtectionReport")
}
