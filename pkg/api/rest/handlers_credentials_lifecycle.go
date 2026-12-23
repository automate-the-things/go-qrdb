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
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// credentialLifecycleOps maps each lifecycle path segment of
// /v1/credentials/{name}/{op} to its one allowed method.
var credentialLifecycleOps = map[string]string{
	"soft-delete": http.MethodPost,
	"undelete":    http.MethodPost,
	"destroy":     http.MethodPost,
	"metadata":    http.MethodPut,
	"describe":    http.MethodGet,
}

// handleCredentialLifecycleOp serves /v1/credentials/{name}/{op} for the
// lifecycle verbs. It reports false when op is not one of them.
func (s *Server) handleCredentialLifecycleOp(w http.ResponseWriter, r *http.Request, name, op string) bool {
	allowed, ok := credentialLifecycleOps[op]
	if !ok {
		return false
	}
	if r.Method != allowed {
		w.Header().Set("Allow", allowed)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	lc, err := service.CredentialLifecycle(s.credentialSvc)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return true
	}
	ctx := r.Context()
	switch op {
	case "soft-delete":
		err = lc.CredentialSoftDelete(ctx, name)
	case "undelete":
		err = lc.CredentialUndelete(ctx, name)
	case "destroy":
		var req transport.CredentialDestroyVersionsRequest
		if !decodeOptionalJSON(w, r, &req) {
			return true
		}
		err = lc.CredentialDestroyVersions(ctx, name, req.Versions...)
	case "metadata":
		var req transport.CredentialSetMetadataRequest
		if !decodeOptionalJSON(w, r, &req) {
			return true
		}
		err = lc.CredentialSetMetadata(ctx, name, req.Metadata)
	case "describe":
		info, derr := lc.CredentialDescribe(ctx, name)
		if derr != nil {
			writeErrorJSON(w, mapHTTPError(derr), derr)
			return true
		}
		resp := transport.CredentialDescribeResponse{
			Name:           info.Name,
			CurrentVersion: info.CurrentVersion,
			Destroyed:      info.Destroyed,
			Metadata:       info.Metadata,
		}
		if !info.DeletedAt.IsZero() {
			at := info.DeletedAt.UTC()
			resp.DeletedAt = &at
		}
		writeJSON(w, resp)
		return true
	}
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return true
	}
	w.WriteHeader(http.StatusNoContent)
	return true
}

// errTrailingJSON reports a request body with input after its one JSON
// value.
var errTrailingJSON = errors.New("request body holds more than one JSON value")

// decodeOptionalJSON decodes the request body into dst; an empty body leaves
// dst zero. A field dst does not name, or any input after the one JSON
// value, is refused: a misspelled selector must not decode to an empty one,
// which a destructive verb reads as "every version". It writes a 400 and
// reports false on a malformed body.
func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if errors.Is(err, io.EOF) {
		return true
	}
	if err == nil {
		var extra json.RawMessage
		if terr := dec.Decode(&extra); !errors.Is(terr, io.EOF) {
			err = errTrailingJSON
		}
	}
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return false
	}
	return true
}
