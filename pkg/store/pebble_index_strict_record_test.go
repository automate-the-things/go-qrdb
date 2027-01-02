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
