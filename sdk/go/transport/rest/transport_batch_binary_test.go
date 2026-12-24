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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// batchSchemaServer is a POST /batch handler that reads the request with the
// server's request schema and acknowledges every batch, recording the ops it
// read.
type batchSchemaServer struct {
	mu       sync.Mutex
	requests int
	ops      []txWireOp
}

func (s *batchSchemaServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req batchWireRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.requests++
	s.ops = append(s.ops, req.Ops...)
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"revision":1,"responses":[]}`))
}

// TestExecuteBatch_BinaryValueRefusedBeforeDispatch proves a batch op whose
// value, key or range end is not valid UTF-8 is refused before anything is
// sent, with the error ExecuteTransaction returns: the server would otherwise
// store, or address, other bytes than the caller's and acknowledge the batch.
func TestExecuteBatch_BinaryValueRefusedBeforeDispatch(t *testing.T) {
	bin := []byte{0x00, 0xff, 0xfe, 0x80, 'a'}
	text := transport.Op{Type: transport.OpPut, Key: []byte("t"), Value: []byte("text")}
	cases := map[string]struct {
		op    transport.Op
		field string
	}{
		"binary value":     {transport.Op{Type: transport.OpPut, Key: []byte("k"), Value: bin}, "value"},
		"binary key":       {transport.Op{Type: transport.OpPut, Key: bin, Value: []byte("v")}, "key"},
		"binary range end": {transport.Op{Type: transport.OpDelete, Key: []byte("k"), RangeEnd: bin}, "range end"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := &batchSchemaServer{}
			hs := httptest.NewServer(srv)
			t.Cleanup(hs.Close)
			rt := newWiredTransport(hs)

			resp, err := rt.ExecuteBatch(context.Background(), []transport.Op{text, tc.op})
			var unsupported *transport.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("ExecuteBatch = (%+v, %v), want *transport.CapabilityUnsupportedError", resp, err)
			}
			want := "rest: POST /batch carries UTF-8 keys and values only; op 1 " + tc.field + " is not valid UTF-8"
			if unsupported.Message != want {
				t.Fatalf("refusal message = %q, want %q", unsupported.Message, want)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if srv.requests != 0 {
				t.Fatalf("server received %d /batch requests (ops %+v), want none", srv.requests, srv.ops)
			}
		})
	}
}

// TestExecuteBatch_UTF8OpsTravelUnchanged proves a UTF-8 key, value and range
// end, multi-byte characters and NUL included, still reach the server
// unchanged.
func TestExecuteBatch_UTF8OpsTravelUnchanged(t *testing.T) {
	srv := &batchSchemaServer{}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	rt := newWiredTransport(hs)

	if _, err := rt.ExecuteBatch(context.Background(), []transport.Op{
		{Type: transport.OpPut, Key: []byte("før"), Value: []byte("efter \x00 ✓")},
		{Type: transport.OpDelete, Key: []byte("a"), RangeEnd: []byte("å")},
	}); err != nil {
		t.Fatalf("ExecuteBatch: %v", err)
	}
	want := []txWireOp{
		{Type: "put", Key: "før", Value: "efter \x00 ✓"},
		{Type: "delete", Key: "a", RangeEnd: "å"},
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if !slices.Equal(srv.ops, want) {
		t.Fatalf("server read ops %+v, want %+v", srv.ops, want)
	}
}
