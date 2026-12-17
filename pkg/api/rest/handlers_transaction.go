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

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Transaction request/response types
// ---------------------------------------------------------------------------

// transactionRequest is the JSON payload for POST /tx.
type transactionRequest struct {
	Compares   []compareJSON `json:"compares"`
	SuccessOps []opJSON      `json:"success_ops"`
	FailureOps []opJSON      `json:"failure_ops"`
}

// compareJSON is the JSON representation of a transaction compare precondition.
// Value is a JSON string sent as its bytes, so it carries UTF-8 only;
// ValueBase64 carries any bytes (encoding/json decodes a []byte from base64,
// RFC 4648). A compare sets at most one of the two.
type compareJSON struct {
	Key            string `json:"key"`
	Target         string `json:"target"`
	Result         string `json:"result"`
	Value          string `json:"value,omitempty"`
	ValueBase64    []byte `json:"value_base64,omitempty"`
	Version        int64  `json:"version,omitempty"`
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
}

// opJSON is the JSON representation of an operation in a transaction or batch.
// Value and ValueBase64 are read as on compareJSON: at most one is set.
type opJSON struct {
	Type        string `json:"type"`
	Key         string `json:"key"`
	Value       string `json:"value,omitempty"`
	ValueBase64 []byte `json:"value_base64,omitempty"`
	RangeEnd    string `json:"range_end,omitempty"`
	LeaseID     int64  `json:"lease_id,omitempty"`
}

// transactionResponse is the JSON payload returned by POST /tx.
type transactionResponseJSON struct {
	Succeeded bool             `json:"succeeded"`
	Revision  int64            `json:"revision"`
	Responses []opResponseJSON `json:"responses"`
}

// opResponseJSON is the JSON representation of an operation result.
type opResponseJSON struct {
	Kvs       []*kvResponse `json:"kvs,omitempty"`
	Count     int64         `json:"count,omitempty"`
	Succeeded bool          `json:"succeeded"`
}

// ---------------------------------------------------------------------------
// Transaction handler
// ---------------------------------------------------------------------------

// handleTransaction handles POST /tx -- executes an atomic compare-and-swap
// transaction. The request body contains compares (preconditions), success
// operations, and failure operations.
func (s *Server) handleTransaction(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	txSvc := s.txSvcFor(w, ctx)
	if txSvc == nil {
		if s.serviceRegistry == nil {
			writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "transaction"})
		}
		return
	}

	var req transactionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}

	compares := make([]service.Compare, len(req.Compares))
	for i, c := range req.Compares {
		target, result, err := parseTxCompare(c.Target, c.Result)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		value, err := jsonValue("compare", i, c.Value, c.ValueBase64)
		if err != nil {
			writeErrorJSON(w, mapHTTPError(err), err)
			return
		}
		compares[i] = service.Compare{
			Key:            []byte(c.Key),
			Target:         target,
			Result:         result,
			Value:          value,
			Version:        c.Version,
			CreateRevision: c.CreateRevision,
			ModRevision:    c.ModRevision,
		}
	}

	successOps, err := jsonToOps(req.SuccessOps)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	failureOps, err := jsonToOps(req.FailureOps)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	resp, err := txSvc.Execute(ctx, compares, successOps, failureOps)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	responses := make([]opResponseJSON, len(resp.Responses))
	for i, opResp := range resp.Responses {
		responses[i] = opResponseJSON{
			Kvs:       kvsToResponse(opResp.Kvs),
			Count:     opResp.Count,
			Succeeded: opResp.Succeeded,
		}
	}

	writeJSON(w, transactionResponseJSON{
		Succeeded: resp.Succeeded,
		Revision:  resp.Revision,
		Responses: responses,
	})
}

// ---------------------------------------------------------------------------
// JSON-to-service conversion helpers
// ---------------------------------------------------------------------------

// jsonToOps converts a slice of opJSON to service.Op values.
func jsonToOps(ops []opJSON) ([]service.Op, error) {
	result := make([]service.Op, len(ops))
	for i, o := range ops {
		opType, err := parseOpType(o.Type)
		if err != nil {
			return nil, err
		}
		value, err := jsonValue("op", i, o.Value, o.ValueBase64)
		if err != nil {
			return nil, err
		}
		result[i] = service.Op{
			Type:     opType,
			Key:      []byte(o.Key),
			Value:    value,
			RangeEnd: []byte(o.RangeEnd),
			LeaseID:  o.LeaseID,
		}
	}
	return result, nil
}

// jsonValue returns the bytes a compare or op carries: value_base64's when
// it is present (any bytes), otherwise value's (a JSON string, UTF-8). A
// compare or op that sends a non-empty value beside value_base64 is refused
// with *ConflictingValueEncodingError rather than one of them dropped.
func jsonValue(field string, index int, value string, valueBase64 []byte) ([]byte, error) {
	if valueBase64 == nil {
		return []byte(value), nil
	}
	if value != "" {
		return nil, &ConflictingValueEncodingError{Field: field, Index: index}
	}
	return valueBase64, nil
}

// compareTargetMap maps JSON string values to CompareTarget constants.
var compareTargetMap = map[string]service.CompareTarget{
	"version":         service.CompareVersion,
	"create_revision": service.CompareCreateRevision,
	"mod_revision":    service.CompareModRevision,
	"value":           service.CompareValue,
}

// compareResultMap maps JSON string values to CompareResult constants.
var compareResultMap = map[string]service.CompareResult{
	"equal":     service.CompareEqual,
	"greater":   service.CompareGreater,
	"less":      service.CompareLess,
	"not_equal": service.CompareNotEqual,
}

// opTypeMap maps JSON string values to OpType constants.
var restOpTypeMap = map[string]service.OpType{
	"put":    service.OpPut,
	"get":    service.OpGet,
	"delete": service.OpDelete,
	"range":  service.OpRange,
}

// parseCompareTarget converts a JSON string to a CompareTarget constant. An
// unknown string is refused: defaulting it to a version compare would let an
// absent key satisfy a guard the caller never wrote.
func parseCompareTarget(s string) (service.CompareTarget, error) {
	if target, ok := compareTargetMap[s]; ok {
		return target, nil
	}
	return 0, &UnknownCompareTargetError{Target: s}
}

// parseCompareResult converts a JSON string to a CompareResult constant. An
// unknown string is refused rather than read as equal.
func parseCompareResult(s string) (service.CompareResult, error) {
	if result, ok := compareResultMap[s]; ok {
		return result, nil
	}
	return 0, &UnknownCompareResultError{Result: s}
}

// parseCompareGuard converts a guard's JSON target and result strings,
// refusing either one that names no compare.
func parseCompareGuard(target, result string) (service.CompareTarget, service.CompareResult, error) {
	t, err := parseCompareTarget(target)
	if err != nil {
		return 0, 0, err
	}
	r, err := parseCompareResult(result)
	if err != nil {
		return 0, 0, err
	}
	return t, r, nil
}

// txDefaultCompareTarget and txDefaultCompareResult are what a POST /tx
// compare that leaves out "target" or "result" reads as, the same fields a
// gRPC compare reads when it leaves the enum unset (docs/transactions/api.md).
const (
	txDefaultCompareTarget = "version"
	txDefaultCompareResult = "equal"
)

// parseTxCompare converts a POST /tx compare's target and result strings. An
// empty target is a version compare and an empty result is equal, as
// documented; a non-empty string that names no compare is still refused
// (UnknownCompareTargetError, UnknownCompareResultError: 400), never read as
// the default.
func parseTxCompare(target, result string) (service.CompareTarget, service.CompareResult, error) {
	if target == "" {
		target = txDefaultCompareTarget
	}
	if result == "" {
		result = txDefaultCompareResult
	}
	return parseCompareGuard(target, result)
}

// parseOpType converts a JSON string to an OpType constant, refusing a string
// that names no op type.
func parseOpType(s string) (service.OpType, error) {
	if opType, ok := restOpTypeMap[s]; ok {
		return opType, nil
	}
	return 0, &UnknownOpTypeError{Type: s}
}
