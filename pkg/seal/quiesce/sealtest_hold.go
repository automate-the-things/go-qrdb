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

//go:build qrdb_sealtest

// The qrdb_sealtest build tag compiles a hold seam into qrdbd for the
// seal-drain integration test, and no release build carries the tag. The
// daemon looks for a quiesce-sealtest directory in its working directory
// holding three FIFOs (held, draining, release) and a file arm naming a
// lease. The first operation that lease admits after arm is written writes
// the lease's name to held and blocks, inside its lease, until release
// reaches EOF. A drain that then finds leases held writes their names to
// draining before it waits. Without the directory both hooks stay nil.

package quiesce

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
)

// sealtestDir is the hold directory, relative to the daemon's working
// directory.
const sealtestDir = "quiesce-sealtest"

func init() {
	dir, err := filepath.Abs(sealtestDir)
	if err != nil {
		return
	}
	if _, err := os.Stat(filepath.Join(dir, "held")); err != nil {
		return
	}
	var (
		fired    atomic.Bool
		holdOnce sync.Once
		drainOne sync.Once
	)
	acquiredHook = func(l *Lease) {
		if fired.Load() {
			return
		}
		armed, err := os.ReadFile(filepath.Join(dir, "arm"))
		if err != nil || strings.TrimSpace(string(armed)) != l.name {
			return
		}
		holdOnce.Do(func() {
			fired.Store(true)
			fifoWrite(filepath.Join(dir, "held"), l.name)
			fifoDrain(filepath.Join(dir, "release"))
		})
	}
	drainWaitHook = func(held []string) {
		if !fired.Load() {
			return
		}
		drainOne.Do(func() {
			fifoWrite(filepath.Join(dir, "draining"), strings.Join(held, "\n"))
		})
	}
}

// fifoWrite opens the FIFO at path, which blocks until the test reads it,
// and writes s.
func fifoWrite(path, s string) {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return
	}
	_, _ = f.WriteString(s)
	_ = f.Close()
}

// fifoDrain reads the FIFO at path until the test closes its end.
func fifoDrain(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	buf := make([]byte, 64)
	for {
		if _, err := f.Read(buf); err != nil {
			break
		}
	}
	_ = f.Close()
}
