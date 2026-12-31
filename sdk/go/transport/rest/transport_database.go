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
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.DatabaseClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// DatabaseClient implementation
// ---------------------------------------------------------------------------

// CreateDatabase creates a new database with the specified engine and storage
// backend. Maps to POST /v1/databases with a JSON request body, which has no
// mode and no connection: a request that sets either is refused with a
// *transport.ConfigError naming the field, and nothing is sent. A barrier
// passphrase over plain HTTP is refused before that, with a
// *transport.BarrierSecretRequiresTLSError.
func (t *Transport) CreateDatabase(ctx context.Context, req transport.CreateDatabaseRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	ctx, err := t.guardSecret(ctx, req)
	if err != nil {
		return nil, err
	}
	if req.Mode != "" {
		return nil, &transport.ConfigError{Field: "mode", Reason: "the REST create request does not carry it"}
	}
	if req.Connection != nil {
		return nil, &transport.ConfigError{Field: "connection", Reason: "the REST create request does not carry it"}
	}

	var info transport.DatabaseInfo
	if err := t.postJSONDecode(ctx, "CreateDatabase", "/v1/databases", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// listedDatabaseName is the one database name GET /v1/databases/{name} does not
// reach: GET /v1/databases/list is the listing.
const listedDatabaseName = "list"

// GetDatabase returns information about a specific database by name.
// Maps to GET /v1/databases/{name}. Returns DatabaseNotFoundError when
// the server responds with 404.
//
// A database named list is read from the listing, whose route has that path.
// The listing does not report compaction policies, so CompactionUnavailable is
// set for it.
func (t *Transport) GetDatabase(ctx context.Context, name string) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if name == listedDatabaseName {
		return t.databaseFromListing(ctx, name)
	}

	reqURL := t.baseURL + "/v1/databases/" + url.PathEscape(name)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "GetDatabase", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "GetDatabase", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return nil, &transport.DatabaseNotFoundError{Name: name}
	}

	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("GetDatabase", resp)
	}

	var info transport.DatabaseInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return nil, &transport.RequestError{Method: "GetDatabase", Err: &jsonDecodeError{Err: err}}
	}

	return &info, nil
}

// databaseFromListing returns the listing's entry for name, or
// DatabaseNotFoundError when it has none.
func (t *Transport) databaseFromListing(ctx context.Context, name string) (*transport.DatabaseInfo, error) {
	infos, err := t.ListDatabases(ctx)
	if err != nil {
		return nil, err
	}
	for i := range infos {
		if infos[i].Name != name {
			continue
		}
		info := infos[i]
		info.CompactionUnavailable = info.Compaction == nil
		return &info, nil
	}
	return nil, &transport.DatabaseNotFoundError{Name: name}
}

// ListDatabases returns information about all databases.
// Maps to GET /v1/databases/list.
func (t *Transport) ListDatabases(ctx context.Context) ([]transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	reqURL := t.baseURL + "/v1/databases/list"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "ListDatabases", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "ListDatabases", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("ListDatabases", resp)
	}

	var listResp transport.ListDatabasesResponse
	if err := json.NewDecoder(resp.Body).Decode(&listResp); err != nil {
		return nil, &transport.RequestError{Method: "ListDatabases", Err: &jsonDecodeError{Err: err}}
	}

	return listResp.Databases, nil
}

// UpdateDatabaseProtocol updates the wire protocol configuration for a
// database. Maps to PATCH /v1/databases/{name}/protocol.
func (t *Transport) UpdateDatabaseProtocol(ctx context.Context, req transport.UpdateDatabaseProtocolRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseProtocol", "/v1/databases/"+url.PathEscape(req.Name)+"/protocol", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// UpdateDatabaseEtcd updates the etcd wire protocol configuration for a
// database. Maps to PATCH /v1/databases/{name}/etcd.
func (t *Transport) UpdateDatabaseEtcd(ctx context.Context, req transport.UpdateDatabaseEtcdRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseEtcd", "/v1/databases/"+url.PathEscape(req.Name)+"/etcd", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// DropDatabase removes a database by name. Maps to DELETE /v1/databases/{name}.
func (t *Transport) DropDatabase(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	reqURL := t.baseURL + "/v1/databases/" + url.PathEscape(name)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, reqURL, nil)
	if err != nil {
		return &transport.RequestError{Method: "DropDatabase", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return &transport.RequestError{Method: "DropDatabase", Err: err}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK {
		return nil
	}

	return t.decodeErrorResponse("DropDatabase", resp)
}

// UpdateDatabaseRaft updates the Raft consensus configuration for a database.
// Maps to PATCH /v1/databases/{name}/raft.
func (t *Transport) UpdateDatabaseRaft(ctx context.Context, req transport.UpdateDatabaseRaftRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseRaft", "/v1/databases/"+url.PathEscape(req.Name)+"/raft", req.Raft, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// ScaleDatabase changes the replication factor of a dedicated-raft database.
// Maps to PATCH /v1/databases/{name}/scale.
func (t *Transport) ScaleDatabase(ctx context.Context, req transport.ScaleDatabaseRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "ScaleDatabase", "/v1/databases/"+url.PathEscape(req.Name)+"/scale", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// UpdateDatabaseBarrier updates the encryption barrier configuration for a
// database. Maps to PATCH /v1/databases/{name}/barrier.
func (t *Transport) UpdateDatabaseBarrier(ctx context.Context, req transport.UpdateDatabaseBarrierRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	ctx, err := t.guardSecret(ctx, req)
	if err != nil {
		return nil, err
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseBarrier", "/v1/databases/"+url.PathEscape(req.Name)+"/barrier", req.Barrier, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// UpdateDatabaseSQL updates a database's SQL settings. Maps to
// PATCH /v1/databases/{name}/sql.
func (t *Transport) UpdateDatabaseSQL(ctx context.Context, req transport.UpdateDatabaseSQLRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseSQL", "/v1/databases/"+url.PathEscape(req.Name)+"/sql", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// UpdateDatabaseCompaction sets a database's scheduled-compaction policy.
// Maps to PATCH /v1/databases/{name}/compaction.
func (t *Transport) UpdateDatabaseCompaction(ctx context.Context, req transport.UpdateDatabaseCompactionRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseCompaction", "/v1/databases/"+url.PathEscape(req.Name)+"/compaction", req, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

// UpdateDatabaseConnection updates the remote connection configuration for a
// database. Maps to PATCH /v1/databases/{name}/connection.
func (t *Transport) UpdateDatabaseConnection(ctx context.Context, req transport.UpdateDatabaseConnectionRequest) (*transport.DatabaseInfo, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var info transport.DatabaseInfo
	if err := t.patchJSONDecode(ctx, "UpdateDatabaseConnection", "/v1/databases/"+url.PathEscape(req.Name)+"/connection", req.Connection, &info); err != nil {
		return nil, err
	}
	return &info, nil
}
