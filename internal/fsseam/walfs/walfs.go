// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package walfs holds the file system every raft WAL go-qrdb opens itself
// (database.OpenWAL) uses, when the power-loss harness installed one. It is
// a separate package so the fsync seam carries no WAL import.
package walfs

import (
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam"
)

// Default is the installed file system, empty in production, which leaves
// the WAL on waldb.DefaultFS().
var Default fsseam.Slot[waldb.FS]

// Options returns opts with waldb.WithFS for the installed file system
// appended, or opts unchanged when none is installed. It never writes into
// the caller's backing array.
func Options(opts []waldb.Option) []waldb.Option {
	if fs, ok := Default.Get(); ok {
		return append(opts[:len(opts):len(opts)], waldb.WithFS(fs))
	}
	return opts
}
