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

package moderncvfs

import (
	// The pure-Go SQLite engine; it registers the database/sql driver
	// DriverName wraps.
	_ "modernc.org/sqlite"
)

// DriverName is the database/sql driver this package registers: the
// modernc.org/sqlite driver, whose connections pass each SQL statement's
// context to the backend calls of their qrdb VFS files (see stmtctx.go).
// A database opened through modernc's own driver name works, but its
// backend calls run under context.Background and cannot be cancelled.
const DriverName = "qrdb-sqlite"
