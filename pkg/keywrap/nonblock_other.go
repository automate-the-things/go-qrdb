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

//go:build !unix

package keywrap

// openNonBlockFlag is the non-Unix counterpart to nonblock_unix.go's
// constant of the same name: a no-op. Named pipes are not a concept
// os.Root.OpenFile has to defend against identically on these platforms
// (notably GOOS=windows, which Root itself already documents separate
// behavior for).
const openNonBlockFlag = 0
