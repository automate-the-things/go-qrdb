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

// resetScopeRegistryForTesting clears the scope registry, so a test can start
// a case from an empty registry.
func resetScopeRegistryForTesting() {
	scopeMu.Lock()
	defer scopeMu.Unlock()
	scopeRegistry = map[Permission]Scope{}
}

// resetRoleGrantRegistryForTesting clears the role-grant registry, so a test
// can start a case from an empty registry.
func resetRoleGrantRegistryForTesting() {
	roleGrantMu.Lock()
	defer roleGrantMu.Unlock()
	roleGrantRegistry = map[Permission]map[string]struct{}{}
}
