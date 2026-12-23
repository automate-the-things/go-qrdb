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

package tenant

import "github.com/jeremyhahn/go-qrdb/pkg/validation"

// dataRootsOverlap reports whether two resolved tenant-directory paths
// refer to the same directory or one is a filesystem ancestor of the
// other. Both are cleaned first. The comparison is separator-aware so
// /data/foo and /data/foo2 do NOT overlap: a naive strings.HasPrefix(b, a)
// would wrongly treat /data/foo2 as nested under /data/foo. Used by the
// deleted-tenant reconcile's residue guard.
func dataRootsOverlap(a, b string) bool { return validation.PathsOverlap(a, b) }

// isPathAncestor reports whether parent is a strict filesystem ancestor of
// child. See validation.IsPathAncestor for the component-aware reasoning that
// makes /data/foo2 NOT a child of /data/foo.
func isPathAncestor(parent, child string) bool { return validation.IsPathAncestor(parent, child) }
