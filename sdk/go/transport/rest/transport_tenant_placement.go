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

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SetTenantPlacementPolicy records req's signed placement policy
// (PUT /v1/tenants/{id}/placement-policy).
func (t *Transport) SetTenantPlacementPolicy(ctx context.Context, req *transport.SetTenantPlacementPolicyRequest) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := req.Validate(); err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: err}
	}
	data, err := json.Marshal(struct {
		Policy []byte `json:"policy"`
	}{Policy: req.Policy})
	if err != nil {
		return nil, &transport.RequestError{Method: "SetTenantPlacementPolicy", Err: &jsonEncodeError{Err: err}}
	}
	return t.doPlacementPolicy(ctx, "SetTenantPlacementPolicy", http.MethodPut, req.TenantID, data)
}

// GetTenantPlacementPolicy reads tenantID's current signed placement policy
// (GET /v1/tenants/{id}/placement-policy).
func (t *Transport) GetTenantPlacementPolicy(ctx context.Context, tenantID string) (*transport.TenantPlacementPolicy, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.doPlacementPolicy(ctx, "GetTenantPlacementPolicy", http.MethodGet, tenantID, nil)
}

func (t *Transport) doPlacementPolicy(ctx context.Context, method, httpMethod, tenantID string, body []byte) (*transport.TenantPlacementPolicy, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	path := "/v1/tenants/" + url.PathEscape(tenantID) + "/placement-policy"
	httpReq, err := http.NewRequestWithContext(ctx, httpMethod, t.baseURL+path, reader)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	if body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse(method, resp)
	}
	var out transport.TenantPlacementPolicy
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, &transport.RequestError{Method: method, Err: &jsonDecodeError{Err: err}}
	}
	return &out, nil
}
