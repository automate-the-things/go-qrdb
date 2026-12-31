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

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.IndexClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// Wire types for index REST communication
// ---------------------------------------------------------------------------

// indexCreateWireRequest matches the JSON payload for POST /index/create.
type indexCreateWireRequest struct {
	Name            string `json:"name"`
	FieldName       string `json:"field_name"`
	Unique          bool   `json:"unique"`
	Sparse          bool   `json:"sparse"`
	Numeric         bool   `json:"numeric"`
	CaseInsensitive bool   `json:"case_insensitive"`
	KeyPrefix       string `json:"key_prefix,omitempty"`
}

// indexDropWireRequest matches the JSON payload for POST /index/drop.
type indexDropWireRequest struct {
	Name string `json:"name"`
}

// indexQueryWireResponse matches the JSON payload returned by GET /index/query.
type indexQueryWireResponse struct {
	Keys []string `json:"keys"`
}

// indexScanWireRequest matches the JSON payload for POST /index/scan. A nil
// bound is left out of the body, which the server reads as an open bound; a
// present one, even empty, is an explicit bound (go-qrdb#36).
type indexScanWireRequest struct {
	IndexName string  `json:"index_name"`
	Start     *string `json:"start,omitempty"`
	End       *string `json:"end,omitempty"`
}

// indexScanWireResponse matches the JSON payload returned by POST /index/scan.
// The server encodes entries as a map of value to keys.
type indexScanWireResponse struct {
	Entries map[string][]string `json:"entries"`
}

// indexListWireResponse matches the JSON payload returned by GET /index/list.
type indexListWireResponse struct {
	Names []string `json:"names"`
}

// ---------------------------------------------------------------------------
// IndexClient implementation
// ---------------------------------------------------------------------------

// IndexCreate creates a new secondary index with the given name, field, and
// configuration. Maps to POST /index/create with a JSON body.
func (t *Transport) IndexCreate(ctx context.Context, name, fieldName string, config transport.IndexConfig) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload := indexCreateWireRequest{
		Name:            name,
		FieldName:       fieldName,
		Unique:          config.Unique,
		Sparse:          config.Sparse,
		Numeric:         config.Numeric,
		CaseInsensitive: config.CaseInsensitive,
		KeyPrefix:       config.KeyPrefix,
	}

	return t.postJSON(ctx, "IndexCreate", "/index/create", payload)
}

// IndexDrop removes a secondary index by name. Maps to POST /index/drop
// with a JSON body containing the index name.
func (t *Transport) IndexDrop(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload := indexDropWireRequest{Name: name}
	return t.postJSON(ctx, "IndexDrop", "/index/drop", payload)
}

// IndexQuery returns entity keys matching an exact value in an index.
// Maps to GET /index/query?index_name=...&value=...
func (t *Transport) IndexQuery(ctx context.Context, indexName, value string) (*transport.IndexQueryResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	reqURL := t.baseURL + "/index/query?" + url.Values{
		"index_name": {indexName},
		"value":      {value},
	}.Encode()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexQuery", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexQuery", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, &transport.IndexNotFoundError{Name: indexName}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("IndexQuery", resp)
	}

	var wireResp indexQueryWireResponse
	if err := json.NewDecoder(resp.Body).Decode(&wireResp); err != nil {
		return nil, &transport.RequestError{Method: "IndexQuery", Err: &jsonDecodeError{Err: err}}
	}

	return &transport.IndexQueryResponse{Keys: wireResp.Keys}, nil
}

// IndexScan returns entries in an index within a value range [start, end).
// Maps to POST /index/scan with a JSON body. A bound that is not valid UTF-8 is
// refused before anything is sent: JSON would replace its bytes, and the scan
// would cover another range.
func (t *Transport) IndexScan(ctx context.Context, indexName string, start, end *string) (*transport.IndexScanResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	for _, bound := range []struct {
		name  string
		value *string
	}{{"start", start}, {"end", end}} {
		if bound.value != nil && !utf8.ValidString(*bound.value) {
			return nil, &transport.CapabilityUnsupportedError{
				Message: "rest: POST /index/scan carries UTF-8 bounds only; " + bound.name + " is not valid UTF-8",
			}
		}
	}

	data, err := json.Marshal(indexScanWireRequest{IndexName: indexName, Start: start, End: end})
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexScan", Err: &jsonEncodeError{Err: err}}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, t.baseURL+"/index/scan", bytes.NewReader(data))
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexScan", Err: err}
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexScan", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, &transport.IndexNotFoundError{Name: indexName}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("IndexScan", resp)
	}

	var wireResp indexScanWireResponse
	if err := json.NewDecoder(resp.Body).Decode(&wireResp); err != nil {
		return nil, &transport.RequestError{Method: "IndexScan", Err: &jsonDecodeError{Err: err}}
	}

	return wireScanToTransport(&wireResp), nil
}

// IndexList returns the names of all registered indexes. Maps to
// GET /index/list.
func (t *Transport) IndexList(ctx context.Context) (*transport.IndexListResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, t.baseURL+"/index/list", nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexList", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "IndexList", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("IndexList", resp)
	}

	var wireResp indexListWireResponse
	if err := json.NewDecoder(resp.Body).Decode(&wireResp); err != nil {
		return nil, &transport.RequestError{Method: "IndexList", Err: &jsonDecodeError{Err: err}}
	}

	return &transport.IndexListResponse{Names: wireResp.Names}, nil
}

// ---------------------------------------------------------------------------
// Wire conversion helpers
// ---------------------------------------------------------------------------

// wireScanToTransport converts the server's map-based scan response to the
// SDK's slice-based IndexScanResponse. Keys are sorted for deterministic
// ordering.
func wireScanToTransport(w *indexScanWireResponse) *transport.IndexScanResponse {
	if w == nil || len(w.Entries) == 0 {
		return &transport.IndexScanResponse{}
	}

	entries := make([]transport.IndexScanEntry, 0, len(w.Entries))
	for val, keys := range w.Entries {
		entries = append(entries, transport.IndexScanEntry{
			Value: val,
			Keys:  keys,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Value < entries[j].Value
	})

	return &transport.IndexScanResponse{Entries: entries}
}
