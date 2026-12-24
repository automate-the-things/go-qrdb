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
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.CredentialClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// CredentialClient implementation
// ---------------------------------------------------------------------------

// CredentialSubmit submits a named credential value.
// Maps to POST /v1/credentials/submit (204 No Content).
func (t *Transport) CredentialSubmit(ctx context.Context, req *transport.CredentialSubmitRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	return t.postJSONDecode(ctx, "CredentialSubmit", "/v1/credentials/submit", req, nil)
}

// CredentialStrategy returns the active credential management strategy.
// Maps to GET /v1/credentials/strategy.
func (t *Transport) CredentialStrategy(ctx context.Context) (*transport.CredentialStrategyResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, t.baseURL+"/v1/credentials/strategy", nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialStrategy", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialStrategy", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("CredentialStrategy", resp)
	}

	var strategyResp transport.CredentialStrategyResponse
	if err := json.NewDecoder(resp.Body).Decode(&strategyResp); err != nil {
		return nil, &transport.RequestError{Method: "CredentialStrategy", Err: &jsonDecodeError{Err: err}}
	}

	return &strategyResp, nil
}

// CredentialDelete removes a named credential.
// Maps to DELETE /v1/credentials/{name}.
func (t *Transport) CredentialDelete(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	reqURL := t.baseURL + credentialPath(name, "")
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, reqURL, nil)
	if err != nil {
		return &transport.RequestError{Method: "CredentialDelete", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return &transport.RequestError{Method: "CredentialDelete", Err: err}
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK {
		return nil
	}

	return notFoundError(t.decodeErrorResponse("CredentialDelete", resp))
}

// CredentialList returns the sorted list of every stored credential
// name. Values are never returned by enumeration.
// Maps to GET /v1/credentials.
func (t *Transport) CredentialList(ctx context.Context, req *transport.CredentialListRequest) (*transport.CredentialListResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	// req is intentionally unused for now — reserved for future
	// filters per the wire contract.
	_ = req

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, t.baseURL+"/v1/credentials", nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialList", Err: err}
	}

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialList", Err: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, t.decodeErrorResponse("CredentialList", resp)
	}

	var listResp transport.CredentialListResponse
	if err := json.NewDecoder(resp.Body).Decode(&listResp); err != nil {
		return nil, &transport.RequestError{Method: "CredentialList", Err: &jsonDecodeError{Err: err}}
	}
	return &listResp, nil
}

// CredentialRotate atomically replaces the current value of a credential
// and returns the previous + new version numbers plus the grace expiry.
// Maps to POST /v1/credentials/{name}/rotate.
func (t *Transport) CredentialRotate(ctx context.Context, req *transport.CredentialRotateRequest) (*transport.CredentialRotateResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialRotate", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return nil, &transport.RequestError{Method: "CredentialRotate", Err: &emptyCredentialNameError{}}
	}

	path := credentialPath(req.Name, "/rotate")
	var resp transport.CredentialRotateResponse
	if err := t.postJSONDecode(ctx, "CredentialRotate", path, req, &resp); err != nil {
		return nil, notFoundError(err)
	}
	return &resp, nil
}

// CredentialSetRotationPolicy sets a credential's scheduled rotation policy
// via PUT /v1/credentials/{name}/rotation-policy.
func (t *Transport) CredentialSetRotationPolicy(ctx context.Context, req *transport.CredentialSetRotationPolicyRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "CredentialSetRotationPolicy", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return &transport.RequestError{Method: "CredentialSetRotationPolicy", Err: &emptyCredentialNameError{}}
	}

	path := credentialPath(req.Name, "/rotation-policy")
	return notFoundError(t.putJSONDecode(ctx, "CredentialSetRotationPolicy", path, req, nil))
}

// CredentialRotationPolicy reads a credential's scheduled rotation policy
// via GET /v1/credentials/{name}/rotation-policy.
func (t *Transport) CredentialRotationPolicy(ctx context.Context, name string) (*transport.CredentialRotationPolicyResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if name == "" {
		return nil, &transport.RequestError{Method: "CredentialRotationPolicy", Err: &emptyCredentialNameError{}}
	}

	path := credentialPath(name, "/rotation-policy")
	var resp transport.CredentialRotationPolicyResponse
	if err := t.getJSONDecode(ctx, "CredentialRotationPolicy", path, &resp); err != nil {
		return nil, notFoundError(err)
	}
	return &resp, nil
}

// CredentialMigrationConflicts lists the credentials whose node-local copy
// differs from the replicated record.
func (t *Transport) CredentialMigrationConflicts(ctx context.Context) (*transport.CredentialMigrationConflictsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	var resp transport.CredentialMigrationConflictsResponse
	if err := t.getJSONDecode(ctx, "CredentialMigrationConflicts", "/v1/credentials/migration-conflicts", &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CredentialResolveMigrationConflict settles one migration conflict by
// import or discard.
func (t *Transport) CredentialResolveMigrationConflict(ctx context.Context, req *transport.CredentialResolveMigrationConflictRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if req == nil {
		return &transport.RequestError{Method: "CredentialResolveMigrationConflict", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return &transport.RequestError{Method: "CredentialResolveMigrationConflict", Err: &emptyCredentialNameError{}}
	}

	path := credentialPath(req.Name, "/migration-resolve")
	return notFoundError(t.postJSONDecode(ctx, "CredentialResolveMigrationConflict", path, req, nil))
}

// CredentialListVersions returns the version history (current +
// non-expired grace) for a credential. Values are never returned.
// Maps to GET /v1/credentials/{name}/versions.
func (t *Transport) CredentialListVersions(ctx context.Context, req *transport.CredentialListVersionsRequest) (*transport.CredentialListVersionsResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: &emptyCredentialNameError{}}
	}

	reqURL := t.baseURL + credentialPath(req.Name, "/versions")
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: err}
	}

	httpResp, err := t.client.Do(httpReq)
	if err != nil {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: err}
	}
	defer func() { _ = httpResp.Body.Close() }()

	if httpResp.StatusCode != http.StatusOK {
		return nil, notFoundError(t.decodeErrorResponse("CredentialListVersions", httpResp))
	}

	var resp transport.CredentialListVersionsResponse
	if err := json.NewDecoder(httpResp.Body).Decode(&resp); err != nil {
		return nil, &transport.RequestError{Method: "CredentialListVersions", Err: &jsonDecodeError{Err: err}}
	}
	return &resp, nil
}

// CredentialGCExpired reaps historical versions whose grace period has
// elapsed and returns the count reaped.
// Maps to POST /v1/credentials/{name}/gc.
func (t *Transport) CredentialGCExpired(ctx context.Context, req *transport.CredentialGCRequest) (*transport.CredentialGCResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialGCExpired", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return nil, &transport.RequestError{Method: "CredentialGCExpired", Err: &emptyCredentialNameError{}}
	}

	path := credentialPath(req.Name, "/gc")
	var resp transport.CredentialGCResponse
	if err := t.postJSONDecode(ctx, "CredentialGCExpired", path, req, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// CredentialStore persists a credential value. Maps to POST /v1/credentials/store.
// The value is carried as a []byte field so encoding/json renders it as base64
// (RFC 4648), preserving arbitrary binary content byte-for-byte.
func (t *Transport) CredentialStore(ctx context.Context, name string, value []byte) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	body := struct {
		Name  string `json:"name"`
		Value []byte `json:"value"`
	}{Name: name, Value: value}
	return t.postJSONDecode(ctx, "CredentialStore", "/v1/credentials/store", body, nil)
}

// CredentialRetrieveBuffer returns the credential value for name in protected
// memory. The JSON response is the wire DTO; it is moved into a buffer and the
// decoded slice wiped.
func (t *Transport) CredentialRetrieveBuffer(ctx context.Context, name string) (*secure.Buffer, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	var resp struct {
		Value transport.WireValue `json:"value"`
	}
	path := credentialPath(name, "/value")
	if err := t.getJSONDecode(ctx, "CredentialRetrieve", path, &resp); err != nil {
		resp.Value.Buffer.Destroy()
		return nil, notFoundError(err)
	}
	return resp.Value.Buffer, nil
}

// CredentialRetrieveVersionBuffer returns the stored value for a specific
// version in protected memory. The JSON response is the wire DTO; it is moved
// into a buffer and the decoded slice wiped.
func (t *Transport) CredentialRetrieveVersionBuffer(ctx context.Context, req *transport.CredentialRetrieveVersionRequest) (*secure.Buffer, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "CredentialRetrieveVersion", Err: &nilRequestError{}}
	}
	if req.Name == "" {
		return nil, &transport.RequestError{Method: "CredentialRetrieveVersion", Err: &emptyCredentialNameError{}}
	}
	var resp struct {
		Value transport.WireValue `json:"value"`
	}
	path := credentialPath(req.Name, "/versions/"+strconv.FormatUint(req.Version, 10))
	if err := t.getJSONDecode(ctx, "CredentialRetrieveVersion", path, &resp); err != nil {
		resp.Value.Buffer.Destroy()
		return nil, notFoundError(err)
	}
	return resp.Value.Buffer, nil
}

// credentialPathSegment encodes a credential name as one /v1/credentials/
// path segment in the escaped name encoding. The server routes and
// authorizes on the once-decoded path, so "%" and "/" are escaped before
// url.PathEscape: db/main travels as db%252Fmain, the decoded path carries
// db%2Fmain, and the server, told so by ?name_encoding=escaped, unescapes
// that segment back to db/main.
func credentialPathSegment(name string) string {
	inner := strings.NewReplacer("%", "%25", "/", "%2F").Replace(name)
	return url.PathEscape(inner)
}

// credentialPath returns the /v1/credentials/{name}{suffix} path for name,
// with the name_encoding=escaped opt-in its segment needs. A segment without
// the opt-in is the name itself, the encoding a client that path-escapes a
// name once keeps.
func credentialPath(name, suffix string) string {
	return "/v1/credentials/" + credentialPathSegment(name) + suffix + "?name_encoding=escaped"
}
