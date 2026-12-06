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

package database

import (
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"

	"github.com/jeremyhahn/go-qrdb/internal/fsseam/walfs"
)

// OpenWAL is waldb.Open for every raft WAL go-qrdb opens itself. It adds
// waldb.WithFS with the file system the power-loss harness installed in the
// module-internal walfs slot, and nothing otherwise, so production opens on
// waldb.DefaultFS().
func OpenWAL(dir string, opts ...waldb.Option) (*waldb.DB, error) {
	if fs, ok := walfs.Default.Get(); ok {
		opts = append(opts[:len(opts):len(opts)], waldb.WithFS(fs))
	}
	return waldb.Open(dir, opts...)
}
