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
	"context"
	"strconv"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Compile-time interface assertion.
var _ transport.TransactionClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// Wire types for transaction REST communication
// ---------------------------------------------------------------------------

// txWireCompare matches the JSON compare shape expected by the REST server.
type txWireCompare struct {
	Key            string `json:"key"`
	Target         string `json:"target"`
	Result         string `json:"result"`
	Value          string `json:"value,omitempty"`
	Version        int64  `json:"version,omitempty"`
	CreateRevision int64  `json:"create_revision,omitempty"`
	ModRevision    int64  `json:"mod_revision,omitempty"`
}

// txWireOp matches the JSON operation shape expected by the REST server.
type txWireOp struct {
	Type     string `json:"type"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	RangeEnd string `json:"range_end,omitempty"`
	LeaseID  int64  `json:"lease_id,omitempty"`
}

// txWireRequest matches the JSON payload for POST /tx.
type txWireRequest struct {
	Compares   []txWireCompare `json:"compares"`
	SuccessOps []txWireOp      `json:"success_ops"`
	FailureOps []txWireOp      `json:"failure_ops"`
	WriteMode  string          `json:"write_mode,omitempty"`
}

// txWireOpResponse matches the JSON operation result from the REST server.
type txWireOpResponse struct {
	Kvs       []*mvccKVWireResponse `json:"kvs,omitempty"`
	Count     int64                 `json:"count,omitempty"`
	Succeeded bool                  `json:"succeeded"`
}

// txWireResponse matches the JSON payload returned by POST /tx.
type txWireResponse struct {
	Succeeded bool               `json:"succeeded"`
	Revision  int64              `json:"revision"`
	Responses []txWireOpResponse `json:"responses"`
}

// ---------------------------------------------------------------------------
// Enum string conversion maps
// ---------------------------------------------------------------------------

// compareTargetStringMap converts transport CompareTarget to the string
// expected by the REST server.
var compareTargetStringMap = map[transport.CompareTarget]string{
	transport.CompareVersion:        "version",
	transport.CompareCreateRevision: "create_revision",
	transport.CompareModRevision:    "mod_revision",
	transport.CompareValue:          "value",
}

// compareResultStringMap converts transport CompareResult to the string
// expected by the REST server.
var compareResultStringMap = map[transport.CompareResult]string{
	transport.CompareEqual:    "equal",
	transport.CompareGreater:  "greater",
	transport.CompareLess:     "less",
	transport.CompareNotEqual: "not_equal",
}

// opTypeStringMap converts transport OpType to the string expected by
// the REST server.
var opTypeStringMap = map[transport.OpType]string{
	transport.OpPut:    "put",
	transport.OpGet:    "get",
	transport.OpDelete: "delete",
	transport.OpRange:  "range",
}

// ---------------------------------------------------------------------------
// TransactionClient implementation
// ---------------------------------------------------------------------------

// ExecuteTransaction atomically evaluates compares and executes the
// corresponding operation set. Maps to POST /tx with a JSON body
// containing compares, success_ops, and failure_ops. When all compares
// succeed, success ops are applied; otherwise failure ops are applied.
func (t *Transport) ExecuteTransaction(ctx context.Context, req *transport.TransactionRequest, opts ...transport.WriteOption) (*transport.TransactionResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if err := refuseNonUTF8(req); err != nil {
		return nil, err
	}

	wireReq := txWireRequest{
		Compares:   comparesToWire(req.Compares),
		SuccessOps: opsToWire(req.SuccessOps),
		FailureOps: opsToWire(req.FailureOps),
	}

	wo := transport.ResolveWriteOptions(opts...)
	if wo.ModeSet {
		wireReq.WriteMode = wo.Mode.String()
	}

	var wireResp txWireResponse
	if err := t.postJSONDecode(ctx, "ExecuteTransaction", "/tx", wireReq, &wireResp); err != nil {
		ops := append(append([]transport.Op{}, req.SuccessOps...), req.FailureOps...)
		return nil, mapOpsNotFoundError(ops, err)
	}

	responses := make([]transport.OpResponse, len(wireResp.Responses))
	for i, wr := range wireResp.Responses {
		kvs := make([]*transport.MVCCKeyValue, len(wr.Kvs))
		for j, wkv := range wr.Kvs {
			kvs[j] = wireKVToTransport(wkv)
		}
		responses[i] = transport.OpResponse{
			Kvs:       kvs,
			Count:     wr.Count,
			Succeeded: wr.Succeeded,
		}
	}

	return &transport.TransactionResponse{
		Succeeded: wireResp.Succeeded,
		Revision:  wireResp.Revision,
		Responses: responses,
	}, nil
}

// ---------------------------------------------------------------------------
// Wire conversion helpers
// ---------------------------------------------------------------------------

// refuseNonUTF8 refuses, before anything is sent, a transaction whose
// compare or op key, value or range end is not valid UTF-8. POST /tx
// carries each of them as a JSON string, and encoding/json replaces every
// invalid byte with U+FFFD, so such bytes would reach the server as other
// bytes: a binary record (MessagePack, protobuf) would be stored changed, a
// compare on a record's real bytes would be evaluated against other bytes,
// and a key would name a different record, so a guarded batch would check
// and write a record other than the one it was built for. The refusal is a
// *transport.CapabilityUnsupportedError, so a guarded batch reports it as an
// unsupported atomic write with nothing written.
func refuseNonUTF8(req *transport.TransactionRequest) error {
	for i, c := range req.Compares {
		if err := checkUTF8("/tx", "compare", i, c.Key, c.Value, nil); err != nil {
			return err
		}
	}
	if err := refuseNonUTF8Ops("/tx", "success op", req.SuccessOps); err != nil {
		return err
	}
	return refuseNonUTF8Ops("/tx", "failure op", req.FailureOps)
}

// refuseNonUTF8Ops refuses, before anything is sent, the first of ops whose
// key, value or range end is not valid UTF-8: opsToWire puts each of them in
// a JSON string, on POST /tx and POST /batch alike. route and kind name the
// request and the op list in the refusal.
func refuseNonUTF8Ops(route, kind string, ops []transport.Op) error {
	for i, op := range ops {
		if err := checkUTF8(route, kind, i, op.Key, op.Value, op.RangeEnd); err != nil {
			return err
		}
	}
	return nil
}

// checkUTF8 checks the index-th compare or op of its kind in a request to
// POST route: it returns the refusal naming the first of key, value and range
// end that is not valid UTF-8, or nil.
func checkUTF8(route, kind string, index int, key, value, rangeEnd []byte) error {
	for _, field := range []struct {
		name  string
		bytes []byte
	}{{"key", key}, {"value", value}, {"range end", rangeEnd}} {
		if !utf8.Valid(field.bytes) {
			return &transport.CapabilityUnsupportedError{
				Message: "rest: POST " + route + " carries UTF-8 keys and values only; " + kind + " " + strconv.Itoa(index) + " " + field.name + " is not valid UTF-8",
			}
		}
	}
	return nil
}

// comparesToWire converts a slice of transport Compares to wire format.
func comparesToWire(compares []transport.Compare) []txWireCompare {
	wire := make([]txWireCompare, len(compares))
	for i, c := range compares {
		wire[i] = txWireCompare{
			Key:            string(c.Key),
			Target:         compareTargetStringMap[c.Target],
			Result:         compareResultStringMap[c.Result],
			Value:          string(c.Value),
			Version:        c.Version,
			CreateRevision: c.CreateRevision,
			ModRevision:    c.ModRevision,
		}
	}
	return wire
}

// opsToWire converts a slice of transport Ops to wire format.
func opsToWire(ops []transport.Op) []txWireOp {
	wire := make([]txWireOp, len(ops))
	for i, op := range ops {
		wire[i] = txWireOp{
			Type:     opTypeStringMap[op.Type],
			Key:      string(op.Key),
			Value:    string(op.Value),
			RangeEnd: string(op.RangeEnd),
			LeaseID:  op.LeaseID,
		}
	}
	return wire
}
