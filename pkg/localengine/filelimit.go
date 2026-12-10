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

package localengine

import "syscall"

// Per-home resource bounds (docs/plans/1729.md, "Resource bounds").
const (
	// HomeMaxOpenFiles is the open-table-file cap of a home's data Pebble.
	HomeMaxOpenFiles = 64
	// HomeVectorMaxOpenFiles is the open-table-file cap of a tenant's
	// vector Pebble.
	HomeVectorMaxOpenFiles = 32
	// HomeMemTableSize is the memtable size of a home's data and vector
	// Pebble stores.
	HomeMemTableSize = 4 << 20
	// HomeFileBudget is the descriptor upper bound of one open home: its
	// data and vector table files plus the WAL, manifest, lock and options
	// files of both stores.
	HomeFileBudget = 104
	// NodeFileReserve is the descriptors the node keeps for itself beside
	// its homes: the node store, listeners, connections and logs.
	NodeFileReserve = 4096
)

// RequiredFiles is the RLIMIT_NOFILE a node with maxOpen tenant homes
// needs: maxOpen × HomeFileBudget + NodeFileReserve.
func RequiredFiles(maxOpen int) uint64 {
	if maxOpen < 0 {
		maxOpen = 0
	}
	return uint64(maxOpen)*HomeFileBudget + NodeFileReserve
}

// CheckFileLimit refuses a boot whose process open-file limit is below
// RequiredFiles(maxOpen), with *FileLimitError naming both numbers. It reads
// the soft limit of the running process.
func CheckFileLimit(maxOpen int) error {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return err
	}
	return checkFileLimit(maxOpen, rl.Cur)
}

// checkFileLimit is CheckFileLimit against an explicit soft limit.
func checkFileLimit(maxOpen int, limit uint64) error {
	required := RequiredFiles(maxOpen)
	if limit < required {
		return &FileLimitError{MaxOpen: maxOpen, Required: required, Limit: limit}
	}
	return nil
}
