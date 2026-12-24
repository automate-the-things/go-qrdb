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

package store

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_NonUniqueStrictCreateRecordsNoStrictFlag proves a
// non-unique create carrying UniqueStrict, which applies as one without the
// flag, records its definition without it, so the catalog keeps no record
// a decoder from before the flag refuses.
func TestPebbleStateMachine_NonUniqueStrictCreateRecordsNoStrictFlag(t *testing.T) {
	s := openExtendedStore(t)
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, UniqueStrict: true})
	if got := applyExtEntries(t, s, append(duplicatePuts(t), create))[3]; got.Value != 1 || len(got.Data) != 0 {
		t.Fatalf("non-unique strict create = %+v, want success", got)
	}
	_, _, opts, err := protocol.DecodeIndexCreateOpts(catalogRecord(t, s))
	if err != nil {
		t.Fatalf("decode catalog record: %v", err)
	}
	if opts.UniqueStrict || opts.Unique || !opts.KeyOrderRecord {
		t.Fatalf("catalog record of a non-unique strict create = %+v, want revised, without UniqueStrict", opts)
	}
	if s.uniqueStrictMarked("by_n") {
		t.Fatal("a non-unique create is marked strict")
	}
}
