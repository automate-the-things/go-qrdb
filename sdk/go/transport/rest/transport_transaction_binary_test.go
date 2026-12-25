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
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// txSchemaServer is a POST /tx handler that reads the request with the
// server's request schema (compares and ops carry their value as a JSON
// string in "value"; any other field is ignored, as encoding/json does) and
// acknowledges every transaction, recording what it read.
type txSchemaServer struct {
	mu       sync.Mutex
	requests int
	compares []string
	ops      []string
}

func (s *txSchemaServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Compares []struct {
			Value string `json:"value"`
		} `json:"compares"`
		SuccessOps []struct {
			Value string `json:"value"`
		} `json:"success_ops"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.requests++
	for _, c := range req.Compares {
		s.compares = append(s.compares, c.Value)
	}
	for _, o := range req.SuccessOps {
		s.ops = append(s.ops, o.Value)
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"succeeded":true,"revision":1,"responses":[]}`))
}

// TestExecuteTransaction_BinaryValueRefusedBeforeDispatch proves a binary
// write and a binary compare are refused before anything is sent: a server
// reading the /tx request schema would otherwise store, or compare against,
// other bytes than the caller's and acknowledge the transaction.
func TestExecuteTransaction_BinaryValueRefusedBeforeDispatch(t *testing.T) {
	bin := []byte{0x00, 0xff, 0xfe, 0x80, 'a'}
	cases := map[string]*transport.TransactionRequest{
		"binary write": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual}},
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: bin}},
		},
		"binary compare": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: bin}},
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("text")}},
		},
		"binary compare key": {
			Compares:   []transport.Compare{{Key: bin, Target: transport.CompareVersion, Result: transport.CompareEqual}},
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("text")}},
		},
		"binary op key": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual}},
			SuccessOps: []transport.Op{{Type: transport.OpPut, Key: bin, Value: []byte("text")}},
		},
		"binary delete range end": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual}},
			SuccessOps: []transport.Op{{Type: transport.OpDelete, Key: []byte("k"), RangeEnd: bin}},
		},
		"binary failure op": {
			Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareVersion, Result: transport.CompareEqual}},
			FailureOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: bin}},
		},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			srv := &txSchemaServer{}
			hs := httptest.NewServer(srv)
			t.Cleanup(hs.Close)
			rt := newWiredTransport(hs)

			resp, err := rt.ExecuteTransaction(context.Background(), req)
			var unsupported *transport.CapabilityUnsupportedError
			if !errors.As(err, &unsupported) {
				t.Fatalf("ExecuteTransaction = (%+v, %v), want *transport.CapabilityUnsupportedError", resp, err)
			}
			srv.mu.Lock()
			defer srv.mu.Unlock()
			if srv.requests != 0 {
				t.Fatalf("server received %d /tx requests (compares %q, ops %q), want none", srv.requests, srv.compares, srv.ops)
			}
		})
	}
}

// TestExecuteTransaction_UTF8ValuesTravelInValue proves a UTF-8 compare and
// op value still reach the server unchanged in "value".
func TestExecuteTransaction_UTF8ValuesTravelInValue(t *testing.T) {
	srv := &txSchemaServer{}
	hs := httptest.NewServer(srv)
	t.Cleanup(hs.Close)
	rt := newWiredTransport(hs)

	resp, err := rt.ExecuteTransaction(context.Background(), &transport.TransactionRequest{
		Compares:   []transport.Compare{{Key: []byte("k"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte("før")}},
		SuccessOps: []transport.Op{{Type: transport.OpPut, Key: []byte("k"), Value: []byte("efter ✓")}},
	})
	if err != nil || !resp.Succeeded {
		t.Fatalf("ExecuteTransaction = (%+v, %v), want succeeded", resp, err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.compares) != 1 || srv.compares[0] != "før" || len(srv.ops) != 1 || srv.ops[0] != "efter ✓" {
		t.Fatalf("server read compares %q ops %q, want [før] [efter ✓]", srv.compares, srv.ops)
	}
}
