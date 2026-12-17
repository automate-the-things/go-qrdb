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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransactionWire_BinaryValuesTravelAsBase64 proves the REST transport
// sends a compare's or op's value that is not valid UTF-8 in value_base64,
// so it survives JSON byte for byte, and keeps sending a UTF-8 value in
// value as before.
func TestTransactionWire_BinaryValuesTravelAsBase64(t *testing.T) {
	bin := []byte{0x00, 0xff, 0xfe, 0x80, 'a'}
	req := txWireRequest{
		Compares: comparesToWire([]transport.Compare{
			{Key: []byte("k"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: bin},
			{Key: []byte("t"), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte("text")},
		}),
		SuccessOps: opsToWire([]transport.Op{
			{Type: transport.OpPut, Key: []byte("k"), Value: bin},
			{Type: transport.OpPut, Key: []byte("t"), Value: []byte("text")},
		}),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var got struct {
		Compares   []map[string]any `json:"compares"`
		SuccessOps []map[string]any `json:"success_ops"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal %s: %v", raw, err)
	}
	for name, fields := range map[string][]map[string]any{"compare": got.Compares, "op": got.SuccessOps} {
		if _, ok := fields[0]["value"]; ok {
			t.Fatalf("binary %s carries value %v; want only value_base64", name, fields[0]["value"])
		}
		enc, _ := fields[0]["value_base64"].(string)
		dec, err := base64.StdEncoding.DecodeString(enc)
		if err != nil || !bytes.Equal(dec, bin) {
			t.Fatalf("binary %s value_base64 = %q (%x, %v), want %x", name, enc, dec, err, bin)
		}
		if fields[1]["value"] != "text" {
			t.Fatalf("text %s value = %v, want %q", name, fields[1]["value"], "text")
		}
		if _, ok := fields[1]["value_base64"]; ok {
			t.Fatalf("text %s carries value_base64; want only value", name)
		}
	}
}
