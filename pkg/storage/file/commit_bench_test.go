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

package file

import (
	"strconv"
	"sync/atomic"
	"testing"
)

// benchCommitKeys hands out distinct keys so every commit writes new records
// rather than overwriting one.
var benchCommitKeys atomic.Uint64

// BenchmarkBatchCommit measures one batch commit of n distinct keys on a REAL
// disk: the fsyncs a commit issues are the cost being measured, and tmpfs
// makes every one of them free. One op is one commit.
func BenchmarkBatchCommit(b *testing.B) {
	value := make([]byte, 128)
	for _, n := range []int{1, 8, 32} {
		b.Run("keys="+strconv.Itoa(n), func(b *testing.B) {
			e, err := New(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = e.Close() })
			b.ResetTimer()
			for b.Loop() {
				batch := e.Batch()
				for range n {
					key := []byte("bench/" + strconv.FormatUint(benchCommitKeys.Add(1), 10))
					if err := batch.Set(key, value); err != nil {
						b.Fatal(err)
					}
				}
				if err := batch.Commit(); err != nil {
					b.Fatal(err)
				}
				_ = batch.Close()
			}
		})
	}
}
