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

package rest

import (
	"context"
	"io"
	"net/http"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/protectionconv"
)

// TenantProtectionReport reports how a tenant's store is protected. Maps to
// GET /v1/tenants/{id}/protection.
func (t *Transport) TenantProtectionReport(ctx context.Context, tenantID string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "TenantProtectionReport", "/v1/tenants/"+url.PathEscape(tenantID)+"/protection")
}

// VolumePoolProtectionReport reports how a pool's volumes are protected on the
// answering node. Maps to GET /v1/volume-pools/{pool}/protection.
func (t *Transport) VolumePoolProtectionReport(ctx context.Context, pool string) (*transport.ProtectionReport, error) {
	return t.protectionReport(ctx, "VolumePoolProtectionReport", "/v1/volume-pools/"+url.PathEscape(pool)+"/protection")
}

// protectionReport reads the report at path; op names the read in an error.
func (t *Transport) protectionReport(ctx context.Context, op, path string) (*transport.ProtectionReport, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, t.baseURL+path, nil)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse(op, resp)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: err}
	}
	report, err := protectionconv.FromJSON(body)
	if err != nil {
		return nil, &transport.RequestError{Method: op, Err: &jsonDecodeError{Err: err}}
	}
	return report, nil
}
