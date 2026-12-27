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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestMVCCEngine_ReloadRevision_RestoresNamedLogHeads: a named log imported
// beneath a running engine accepts appends once ReloadRevision runs, at the
// index after the imported entries; before it, the engine's in-memory
// registry has no such log and refuses the append.
func TestMVCCEngine_ReloadRevision_RestoresNamedLogHeads(t *testing.T) {
	src, srcStg := newMVCCEngine(t, WithMVCCLogs(vlog.NewChain()))
	applyMVCCEntries(t, src, []sm.Entry{vlogCreateEntry(1), vlogAppendEntry(2, "a", "b", "c")})

	dst, dstStg := newMVCCEngine(t, WithMVCCLogs(vlog.NewChain()))
	copyStorage(t, srcStg, dstStg)
	res := applyMVCCEntries(t, dst, []sm.Entry{vlogAppendEntry(1, "x")})
	if _, ok := protocol.DecodeAppError(res[0].Data); !ok {
		t.Fatalf("append before the reload = %+v; want the in-memory registry to refuse it (the test would prove nothing)", res[0])
	}

	if err := dst.ReloadRevision(); err != nil {
		t.Fatalf("ReloadRevision: %v", err)
	}
	res = applyMVCCEntries(t, dst, []sm.Entry{vlogAppendEntry(2, "d")})
	if _, ok := protocol.DecodeAppError(res[0].Data); ok {
		t.Fatalf("append to the restored log after the reload refused: %+v", res[0])
	}
	if res[0].Value != 3 {
		t.Fatalf("append first index = %d, want 3 (after the three imported entries)", res[0].Value)
	}
	if head := lookupHead(t, dst); head.Size != 4 {
		t.Fatalf("head size = %d, want 4", head.Size)
	}
}
