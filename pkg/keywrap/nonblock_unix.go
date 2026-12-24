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

//go:build unix

package keywrap

import "syscall"

// openNonBlockFlag is OR'd into readKeyFile's Open flags so opening a
// named pipe (FIFO) planted inside the confined key directory never
// blocks waiting for a writer: POSIX requires O_NONBLOCK|O_RDONLY to
// return immediately regardless of whether a writer has opened the
// other end. It is a no-op on a regular file.
const openNonBlockFlag = syscall.O_NONBLOCK
