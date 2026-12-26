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

package permission

// unregisterForTesting removes the given permissions from the registry. It
// exists so a test that registers a probe permission can leave the
// process-global registry as it found it: TestEveryPermissionDeclaresItsScope
// walks All(), and a probe left behind by an earlier test reads as an
// undeclared built-in. Production code never unregisters a permission, so the
// helper lives in a test file and is absent from the binary.
func unregisterForTesting(perms ...Permission) {
	mu.Lock()
	defer mu.Unlock()
	for _, p := range perms {
		delete(registry, p)
	}
}
