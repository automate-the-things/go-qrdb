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
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// MVCC response types
// ---------------------------------------------------------------------------

// rangeResponse is the JSON payload returned by GET /kv/range.
type rangeResponse struct {
	Kvs      []*kvResponse `json:"kvs"`
	Count    int64         `json:"count"`
	Revision int64         `json:"revision,omitempty"`
}

// revisionResponse is the JSON payload returned by GET /kv/revision.
type revisionResponse struct {
	Revision int64 `json:"revision"`
}

// compactRequest is the JSON payload for POST /kv/compact.
type compactRequest struct {
	Revision int64 `json:"revision"`
}

// restoreRevisionRequest is the JSON payload for POST /kv/restore. Prefix
// and Keys are []byte / [][]byte, not string, so an arbitrary byte-valued
// key or prefix round-trips byte-for-byte through the base64 (RFC 4648)
// encoding encoding/json applies to []byte -- the same convention kvResponse
// uses for Key/Value.
type restoreRevisionRequest struct {
	Revision int64    `json:"revision"`
	Prefix   []byte   `json:"prefix,omitempty"`
	Keys     [][]byte `json:"keys,omitempty"`
	DryRun   bool     `json:"dry_run,omitempty"`
	Force    bool     `json:"force,omitempty"`
}

// restoreKeyChangeResponse is the JSON representation of one restore plan
// entry. Key is []byte for the same binary-safety reason as
// restoreRevisionRequest.
type restoreKeyChangeResponse struct {
	Key          []byte                `json:"key"`
	Action       service.RestoreAction `json:"action"`
	FromRevision int64                 `json:"from_revision,omitempty"`
	ToRevision   int64                 `json:"to_revision,omitempty"`
	ValueBytes   int64                 `json:"value_bytes,omitempty"`
}

// restoreRevisionResponse is the JSON payload returned by POST /kv/restore.
type restoreRevisionResponse struct {
	Revision   int64                      `json:"revision"`
	Changes    []restoreKeyChangeResponse `json:"changes"`
	Conflicts  []restoreKeyChangeResponse `json:"conflicts,omitempty"`
	Applied    int                        `json:"applied"`
	Skipped    int                        `json:"skipped"`
	Conflicted int                        `json:"conflicted"`
	DryRun     bool                       `json:"dry_run"`
}

// ---------------------------------------------------------------------------
// Range handler
// ---------------------------------------------------------------------------

// handleRange handles GET /kv/range -- retrieves key-value pairs in a range.
// Query parameters:
//   - start: range start key (required)
//   - end: range end key (optional, single key when absent)
//   - limit: maximum number of results
//   - revision: read at historical revision
//   - count-only: return count without values (true/false)
//   - keys-only: return keys without values (true/false)
//   - sort-order: none, ascend, descend
//   - sort-target: key, version, create_revision, mod_revision, value
//   - consistency: strong|linearizable|eventual (optional; absent = default)
func (s *Server) handleRange(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	mvccSvc := s.mvccSvcFor(w, ctx)
	if mvccSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "mvcc"})
		}
		return
	}

	q := r.URL.Query()

	startStr := q.Get("start")
	if startStr == "" {
		writeErrorJSON(w, http.StatusBadRequest, &MissingParameterError{Param: "start"})
		return
	}
	start := []byte(startStr)

	var end []byte
	if endStr := q.Get("end"); endStr != "" {
		end = []byte(endStr)
	}

	var opts []service.RangeOption

	if limitStr := q.Get("limit"); limitStr != "" {
		limit, err := strconv.ParseInt(limitStr, 10, 64)
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, &InvalidParameterError{Param: "limit", Err: err})
			return
		}
		opts = append(opts, service.WithLimit(limit))
	}

	if revStr := q.Get("revision"); revStr != "" {
		rev, err := strconv.ParseInt(revStr, 10, 64)
		if err != nil {
			writeErrorJSON(w, http.StatusBadRequest, &InvalidParameterError{Param: "revision", Err: err})
			return
		}
		opts = append(opts, service.WithRevision(rev))
	}

	if q.Get("count-only") == "true" {
		opts = append(opts, service.WithCountOnly())
	}

	if q.Get("keys-only") == "true" {
		opts = append(opts, service.WithKeysOnly())
	}

	sortOrder := parseSortOrder(q.Get("sort-order"))
	sortTarget := parseSortTarget(q.Get("sort-target"))
	if sortOrder != service.SortNone || sortTarget != service.SortByKey {
		opts = append(opts, service.WithSort(sortOrder, sortTarget))
	}

	consistOpts, consistSpecified, consistOK := parseConsistencyParam(w, q)
	if !consistOK {
		return
	}

	var kvs []*service.KeyValue
	var count, revision int64
	var err error
	if consistSpecified {
		kvs, count, revision, err = mvccSvc.RangeWithConsistency(ctx, start, end, consistOpts, opts...)
	} else {
		kvs, count, revision, err = mvccSvc.Range(ctx, start, end, opts...)
	}
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, rangeResponse{
		Kvs:      kvsToResponse(kvs),
		Count:    count,
		Revision: revision,
	})
}

// ---------------------------------------------------------------------------
// Compact handler
// ---------------------------------------------------------------------------

// handleCompact handles POST /kv/compact -- compacts MVCC revisions.
func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	mvccSvc := s.mvccSvcFor(w, ctx)
	if mvccSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "mvcc"})
		}
		return
	}

	var req compactRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	if err := mvccSvc.Compact(ctx, req.Revision); err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, okResponse{Status: "ok"})
}

// ---------------------------------------------------------------------------
// Current revision handler
// ---------------------------------------------------------------------------

// handleCurrentRevision handles GET /kv/revision -- returns the current
// MVCC revision.
func (s *Server) handleCurrentRevision(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	mvccSvc := s.mvccSvcFor(w, ctx)
	if mvccSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "mvcc"})
		}
		return
	}

	rev, err := mvccSvc.CurrentRevision(ctx)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, revisionResponse{Revision: rev})
}

// ---------------------------------------------------------------------------
// Restore handler
// ---------------------------------------------------------------------------

// handleRestoreToRevision handles POST /kv/restore -- returns a bounded set
// of keys to the value they held at an earlier MVCC revision by proposing
// new writes (a logical undo, never a Raft rewind). Exactly one of the
// request's prefix and keys must be set.
func (s *Server) handleRestoreToRevision(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	mvccSvc := s.mvccSvcFor(w, ctx)
	if mvccSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "mvcc"})
		}
		return
	}

	var req restoreRevisionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	keys := make([]string, len(req.Keys))
	for i, k := range req.Keys {
		keys[i] = string(k)
	}

	result, err := mvccSvc.RestoreToRevision(ctx, &service.RestoreRevisionRequest{
		Revision: req.Revision,
		Prefix:   string(req.Prefix),
		Keys:     keys,
		DryRun:   req.DryRun,
		Force:    req.Force,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, restoreResultToResponse(result))
}

// movePrefixRequest is the JSON body of POST /kv/move-prefix. Every key and
// value is []byte, base64 on the wire, so a binary key or page value
// round-trips byte-identical; types, targets and results take the
// transaction verbs' names (POST /tx).
type movePrefixRequest struct {
	Src          []byte               `json:"src"`
	Dst          []byte               `json:"dst"`
	ExpectedKeys int64                `json:"expected_keys"`
	Ops          []movePrefixOpJSON   `json:"ops,omitempty"`
	Compares     []movePrefixCompJSON `json:"compares,omitempty"`
}

// movePrefixOpJSON is one op a MovePrefix applies in its revision.
type movePrefixOpJSON struct {
	Type     string `json:"type"`
	Key      []byte `json:"key"`
	Value    []byte `json:"value,omitempty"`
	RangeEnd []byte `json:"range_end,omitempty"`
	LeaseID  int64  `json:"lease_id,omitempty"`
}

// movePrefixCompJSON is one compare of a MovePrefix's read set.
type movePrefixCompJSON struct {
	Key            []byte `json:"key"`
	Target         string `json:"target"`
	Result         string `json:"result"`
	Value          []byte `json:"value,omitempty"`
	Version        int64  `json:"version,omitempty"`
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
}

// movePrefixResponse is the JSON answer of POST /kv/move-prefix.
type movePrefixResponse struct {
	Revision int64 `json:"revision"`
}

// handleMovePrefix handles POST /kv/move-prefix -- every live key under src
// re-homed under dst in one revision through the scoped MVCC service's
// service.PrefixMover (go-qrdb#926).
func (s *Server) handleMovePrefix(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	mvccSvc := s.mvccSvcFor(w, ctx)
	if mvccSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "mvcc"})
		}
		return
	}

	var req movePrefixRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	mover, ok := mvccSvc.(service.PrefixMover)
	if !ok {
		err := &service.PrefixMoveUnsupportedError{}
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	ops := make([]service.Op, len(req.Ops))
	for i, op := range req.Ops {
		opType, err := parseOpType(op.Type)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		ops[i] = service.Op{Type: opType, Key: op.Key, Value: op.Value, RangeEnd: op.RangeEnd, LeaseID: op.LeaseID}
	}
	compares := make([]service.Compare, len(req.Compares))
	for i, c := range req.Compares {
		target, result, err := parseCompareGuard(c.Target, c.Result)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		compares[i] = service.Compare{
			Key:            c.Key,
			Target:         target,
			Result:         result,
			Value:          c.Value,
			Version:        c.Version,
			CreateRevision: c.CreateRevision,
			ModRevision:    c.ModRevision,
		}
	}

	rev, err := mover.MovePrefix(ctx, &service.MovePrefixRequest{
		Src:          string(req.Src),
		Dst:          string(req.Dst),
		ExpectedKeys: req.ExpectedKeys,
		Ops:          ops,
		Compares:     compares,
	})
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	writeJSON(w, movePrefixResponse{Revision: rev})
}

// restoreChangeToResponse converts a service RestoreKeyChange to its JSON
// response representation.
func restoreChangeToResponse(c service.RestoreKeyChange) restoreKeyChangeResponse {
	return restoreKeyChangeResponse{
		Key:          []byte(c.Key),
		Action:       c.Action,
		FromRevision: c.FromRevision,
		ToRevision:   c.ToRevision,
		ValueBytes:   c.ValueBytes,
	}
}

// restoreChangesToResponse converts a slice of service RestoreKeyChange to
// their JSON response representation.
func restoreChangesToResponse(changes []service.RestoreKeyChange) []restoreKeyChangeResponse {
	out := make([]restoreKeyChangeResponse, len(changes))
	for i, c := range changes {
		out[i] = restoreChangeToResponse(c)
	}
	return out
}

// restoreResultToResponse converts a service RestoreRevisionResult to its
// JSON response representation.
func restoreResultToResponse(result *service.RestoreRevisionResult) restoreRevisionResponse {
	return restoreRevisionResponse{
		Revision:   result.Revision,
		Changes:    restoreChangesToResponse(result.Changes),
		Conflicts:  restoreChangesToResponse(result.Conflicts),
		Applied:    result.Applied,
		Skipped:    result.Skipped,
		Conflicted: result.Conflicted,
		DryRun:     result.DryRun,
	}
}

// ---------------------------------------------------------------------------
// Sort parsing helpers
// ---------------------------------------------------------------------------

// sortOrderMap maps query parameter string values to SortOrder constants.
var sortOrderMap = map[string]service.SortOrder{
	"":        service.SortNone,
	"none":    service.SortNone,
	"ascend":  service.SortAscend,
	"descend": service.SortDescend,
}

// sortTargetMap maps query parameter string values to SortTarget constants.
var sortTargetMap = map[string]service.SortTarget{
	"":                service.SortByKey,
	"key":             service.SortByKey,
	"version":         service.SortByVersion,
	"create_revision": service.SortByCreateRevision,
	"mod_revision":    service.SortByModRevision,
	"value":           service.SortByValue,
}

// parseSortOrder converts a query parameter string to a SortOrder constant.
func parseSortOrder(s string) service.SortOrder {
	if order, ok := sortOrderMap[s]; ok {
		return order
	}
	return service.SortNone
}

// parseSortTarget converts a query parameter string to a SortTarget constant.
func parseSortTarget(s string) service.SortTarget {
	if target, ok := sortTargetMap[s]; ok {
		return target
	}
	return service.SortByKey
}
