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
	"net/http"
)

// ---------------------------------------------------------------------------
// Batch request/response types
// ---------------------------------------------------------------------------

// batchRequest is the JSON payload for POST /batch.
type batchRequest struct {
	Ops []opJSON `json:"ops"`
}

// batchResponse is the JSON payload returned by POST /batch.
type batchResponse struct {
	Responses []opResponseJSON `json:"responses"`
	Revision  int64            `json:"revision"`
}

// ---------------------------------------------------------------------------
// Batch handler
// ---------------------------------------------------------------------------

// handleBatch handles POST /batch -- executes multiple operations atomically.
// All operations in the batch succeed or fail together within a single MVCC
// revision.
func (s *Server) handleBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	batchSvc := s.batchSvcFor(w, ctx)
	if batchSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "batch"})
		}
		return
	}

	var req batchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	ops, err := jsonToOps(req.Ops)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	result, err := batchSvc.Execute(ctx, ops)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	responses := make([]opResponseJSON, len(result.Responses))
	for i, opResp := range result.Responses {
		responses[i] = opResponseJSON{
			Kvs:       kvsToResponse(opResp.Kvs),
			Count:     opResp.Count,
			Succeeded: opResp.Succeeded,
		}
	}

	writeJSON(w, batchResponse{Responses: responses, Revision: result.Revision})
}

// ---------------------------------------------------------------------------
// Batch import types
// ---------------------------------------------------------------------------

// batchImportResponse is the JSON payload returned by POST /batch/import.
type batchImportResponse struct {
	Total     int                    `json:"total"`
	Succeeded int                    `json:"succeeded"`
	Failed    int                    `json:"failed"`
	Errors    []batchImportErrorJSON `json:"errors,omitempty"`
}

// batchImportErrorJSON represents a single import error in the JSON response.
type batchImportErrorJSON struct {
	Row     int    `json:"row"`
	Key     string `json:"key"`
	Message string `json:"message"`
}
