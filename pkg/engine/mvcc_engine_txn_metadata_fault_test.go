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

package engine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func TestMVCCEngine_TransactionRead_CorruptMetadataFailsTheTransaction(t *testing.T) {
	eng, stg := newMVCCEngine(t)
	defer func() { _ = stg.Close() }()
	defer func() { _ = eng.Close(context.Background()) }()

	applyMVCCEntries(t, eng, []sm.Entry{mvccPutEntry(1, []byte("k"), []byte("v1"), 0)})
	before := mvccRevision(t, eng)
	corrupt := stg.Batch()
	if err := corrupt.Set(mvcc.EncodeMetaKey([]byte("k")), []byte{0xff}); err != nil {
		t.Fatalf("corrupt the metadata entry: %v", err)
	}
	// A range reads an entry's metadata from its revision-index record.
	for rev := int64(1); rev <= before; rev++ {
		if err := corrupt.Set(mvcc.EncodeRevIndexKey(rev, []byte("k")), []byte{0xff}); err != nil {
			t.Fatalf("corrupt the change record: %v", err)
		}
	}
	if err := corrupt.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	_ = corrupt.Close()

	for _, read := range [][]byte{
		txnGetOp("k"),
		mustEncode(protocol.EncodeOp(protocol.OpMVCCRange, []byte("a"), nil, []byte("z"), 0)),
	} {
		cmd := mustEncode(protocol.EncodeTransaction(nil, [][]byte{txnPutOp("other", []byte("o")), read}, nil))
		results := make([]sm.Result, 1)
		err := eng.Update(context.Background(), []sm.Entry{{Index: 2, Cmd: cmd}}, results)
		var nf *mvcc.KeyNotFoundError
		if err == nil || errors.As(err, &nf) {
			t.Fatalf("Update = %v (result %q), want the metadata fault to fail the transaction", err, results[0].Data)
		}
		if bytes.HasPrefix(results[0].Data, []byte{1}) {
			t.Fatalf("result %q reports a committed transaction over corrupt metadata", results[0].Data)
		}
		assertNotWritten(t, eng, "other")
		if after := mvccRevision(t, eng); after != before {
			t.Fatalf("revision moved from %d to %d on a failed transaction", before, after)
		}
	}
}
