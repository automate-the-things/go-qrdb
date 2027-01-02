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
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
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

// indexScanRequest is the JSON payload for POST /index/scan. Start and End are
// pointers because an absent bound is open, while a present one, even empty, is
// an explicit bound (go-qrdb#36).
type indexScanRequest struct {
	IndexName string  `json:"index_name"`
	Start     *string `json:"start"`
	End       *string `json:"end"`
}

// indexScanResponse is the JSON payload returned by POST /index/scan.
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

// decodeIndexRequest decodes the JSON body of an index request into v. It
// decodes as json.Decoder does, except that a string holding invalid UTF-8 or
// an unpaired surrogate escape is an error: json.Decoder puts U+FFFD in its
// place, and the request would then name another index, key scope or range than
// the one the caller sent. A U+FFFD the caller sent is text like any other.
// Input after the one JSON value, other than white space, is an error too.
func decodeIndexRequest(r *http.Request, v any) error {
	dec := jsontext.NewDecoder(r.Body, json.DefaultOptionsV1(), jsontext.AllowInvalidUTF8(false))
	if err := jsonv2.UnmarshalDecode(dec, v); err != nil {
		return err
	}
	if _, err := dec.ReadToken(); err == nil {
		return &TrailingDataError{}
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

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
	if err := decodeIndexRequest(r, &req); err != nil {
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
	if err := decodeIndexRequest(r, &req); err != nil {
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

// handleIndexScan handles POST /index/scan -- returns entries in the specified
// index within the value range [start, end). The body carries index_name
// (required) and the optional bounds start and end.
func (s *Server) handleIndexScan(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	indexSvc := s.indexSvcFor(w, ctx)
	if indexSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "index"})
		}
		return
	}

	var req indexScanRequest
	if err := decodeIndexRequest(r, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	if req.IndexName == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "index_name"})
		return
	}

	// An absent bound stays nil, which the service reads as open; a present
	// one, even empty, is a non-nil slice and so an explicit bound
	// (go-qrdb#36). That is what lets a one-sided range return its matches
	// instead of an empty result.
	var start, end []byte
	if req.Start != nil {
		start = append([]byte{}, *req.Start...)
	}
	if req.End != nil {
		end = append([]byte{}, *req.End...)
	}

	entries, err := indexSvc.Scan(ctx, req.IndexName, start, end)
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
