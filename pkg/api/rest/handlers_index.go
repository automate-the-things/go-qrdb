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

	"github.com/jeremyhahn/go-qrdb/pkg/index"
)

// ---------------------------------------------------------------------------
// Index request/response types
// ---------------------------------------------------------------------------

// indexCreateRequest is the JSON payload for POST /index/create.
type indexCreateRequest struct {
	Name      string `json:"name"`
	FieldName string `json:"field_name"`
	Unique    bool   `json:"unique"`
	Sparse    bool   `json:"sparse"`
	// Numeric encodes field values as order-preserving numeric terms so byte
	// ordering matches numeric ordering. The field was absent entirely, so a
	// numeric index was unreachable over REST (go-qrdb#34).
	Numeric bool `json:"numeric"`
	// CaseInsensitive marks the POSITIVE claim, so an absent value means a
	// case-SENSITIVE index -- what every request predating the field meant.
	CaseInsensitive bool `json:"case_insensitive"`
	// KeyPrefix scopes the index to keys under it, relative to the index
	// name's namespace; empty covers every key.
	KeyPrefix string `json:"key_prefix"`
}

// indexDropRequest is the JSON payload for POST /index/drop.
type indexDropRequest struct {
	Name string `json:"name"`
}

// indexQueryResponse is the JSON payload returned by GET /index/query.
type indexQueryResponse struct {
	Keys []string `json:"keys"`
}

// indexScanResponse is the JSON payload returned by GET /index/scan.
type indexScanResponse struct {
	Entries map[string][]string `json:"entries"`
}

// indexListResponse is the JSON payload returned by GET /index/list.
type indexListResponse struct {
	Names []string `json:"names"`
}

// ---------------------------------------------------------------------------
// Index handlers
// ---------------------------------------------------------------------------

// handleIndexCreate handles POST /index/create -- creates a new secondary
// index with the specified configuration.
func (s *Server) handleIndexCreate(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	var req indexCreateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	config := index.IndexConfig{
		Unique: req.Unique,
		Sparse: req.Sparse,
		// index.IndexConfig names the field for the DEFAULT, so its zero value
		// is case-INSENSITIVE. It must be set explicitly at every construction
		// site now that the engine derives the index's case behaviour from the
		// config instead of hardcoding CaseSensitive:true (go-qrdb#34).
		CaseSensitive: !req.CaseInsensitive,
		KeyPrefix:     req.KeyPrefix,
	}
	if req.Numeric {
		config.ValueType = index.IndexValueTypeNumeric
	}

	if err := indexSvc.CreateIndex(ctx, req.Name, req.FieldName, config); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, okResponse{Status: "ok"})
}

// handleIndexDrop handles POST /index/drop -- removes a secondary index
// by name.
func (s *Server) handleIndexDrop(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	var req indexDropRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	if err := indexSvc.DropOwnedIndex(ctx, req.Name, index.ExplicitOwner); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, okResponse{Status: "ok"})
}

// handleIndexQuery handles GET /index/query -- returns keys matching
// an exact value in the specified index.
// Query parameters: index_name (required), value (required).
func (s *Server) handleIndexQuery(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	q := r.URL.Query()

	indexName := q.Get("index_name")
	if indexName == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "index_name"})
		return
	}

	value := q.Get("value")
	if value == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "value"})
		return
	}

	keys, err := indexSvc.Query(ctx, indexName, []byte(value))
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	stringKeys := make([]string, len(keys))
	for i, k := range keys {
		stringKeys[i] = string(k)
	}

	writeJSON(w, indexQueryResponse{Keys: stringKeys})
}

// handleIndexScan handles GET /index/scan -- returns entries in the specified
// index within the value range [start, end).
// Query parameters: index_name (required), start (required), end (required).
func (s *Server) handleIndexScan(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	q := r.URL.Query()

	indexName := q.Get("index_name")
	if indexName == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "index_name"})
		return
	}

	// An absent start/end query parameter is an OPEN bound (nil); a present one
	// — even empty — is an explicit bound (go-qrdb#36). Distinguishing the two
	// is what lets a one-sided range return its matches instead of an empty
	// result.
	var start, end []byte
	if q.Has("start") {
		start = []byte(q.Get("start"))
		if start == nil {
			start = []byte{}
		}
	}
	if q.Has("end") {
		end = []byte(q.Get("end"))
		if end == nil {
			end = []byte{}
		}
	}

	entries, err := indexSvc.Scan(ctx, indexName, start, end)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	stringEntries := make(map[string][]string, len(entries))
	for val, keys := range entries {
		skeys := make([]string, len(keys))
		for i, k := range keys {
			skeys[i] = string(k)
		}
		stringEntries[val] = skeys
	}

	writeJSON(w, indexScanResponse{Entries: stringEntries})
}

// handleIndexList handles GET /index/list -- returns the names of all
// registered secondary indexes.
func (s *Server) handleIndexList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	names, err := indexSvc.ListIndexes(ctx)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, indexListResponse{Names: names})
}
