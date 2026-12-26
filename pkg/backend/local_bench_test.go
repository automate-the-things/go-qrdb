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

package backend_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
)

// benchPutKeys hands out distinct keys so the benchmark measures the commit
// path rather than one key's history.
var benchPutKeys atomic.Uint64

// BenchmarkLocalBackend_ParallelPut is the standalone write path end to end --
// LocalBackend over the MVCC engine over the file engine, on a REAL disk --
// with many concurrent proposers, the shape the lease sweep, keepalives and
// client writes have on a busy node. One op is one acknowledged Put.
func BenchmarkLocalBackend_ParallelPut(b *testing.B) {
	stg, err := file.New(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = stg.Close() })
	eng, err := engine.NewMVCCEngine(stg)
	if err != nil {
		b.Fatal(err)
	}
	host := backend.NewLocalBackend(eng)
	ctx := context.Background()
	value := make([]byte, 128)

	b.SetParallelism(4)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := []byte("bench/" + strconv.FormatUint(benchPutKeys.Add(1), 10))
			cmd, err := protocol.EncodeMVCCPut(key, value, 0)
			if err != nil {
				b.Error(err)
				return
			}
			if _, err := host.SyncPropose(ctx, 0, cmd); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
