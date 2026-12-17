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

package protocol

import "testing"

// TestDecodeOpExt_CountOnly accepts the count-only flag, alone and with
// prev_kv, and still refuses a flag no replica knows.
func TestDecodeOpExt_CountOnly(t *testing.T) {
	for _, flags := range []byte{OpFlagCountOnly, OpFlagCountOnly | OpFlagPrevKV} {
		got, err := decodeOpExt([]byte{flags})
		if err != nil || got != flags {
			t.Fatalf("decodeOpExt(%#x) = (%#x, %v), want (%#x, nil)", flags, got, err, flags)
		}
	}
	if _, err := decodeOpExt([]byte{0x04}); err == nil {
		t.Fatal("decodeOpExt(0x04) accepted an unknown flag")
	}
}
