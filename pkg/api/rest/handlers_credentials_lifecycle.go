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
		writeErrorJSON(w, http.StatusNotImplemented, err)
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

// decodeOptionalJSON decodes the request body into dst; an empty body leaves
// dst zero. It writes a 400 and reports false on a malformed body.
func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil && !errors.Is(err, io.EOF) {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return false
	}
	return true
}
