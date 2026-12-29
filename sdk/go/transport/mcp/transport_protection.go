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

package mcp

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/protectionconv"
)

// TenantProtectionReport reports how a tenant's store is protected.
func (t *Transport) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "TenantProtectionReport", "qrdb_tenant_protection_report",
		map[string]any{"tenant_id": tenantID})
}

// VolumePoolProtectionReport reports how a pool's volumes are protected on the
// answering node.
func (t *Transport) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "VolumePoolProtectionReport", "qrdb_volume_pool_protection_report",
		map[string]any{"pool": pool})
}

// protectionReport calls one of the two report tools; op names the read in an
// error.
func (t *Transport) protectionReport(ctx context.Context, op, tool string, args map[string]any) (*transport.ProtectionReport, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	text, err := t.callTool(ctx, tool, args)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	report, err := protectionconv.FromJSON([]byte(text))
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: &jsonDecodeError{Err: err}}
	}
	return report, nil
}
