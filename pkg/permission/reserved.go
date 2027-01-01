// Copyright (c) 2026 Jeremy Hahn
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

package permission

import "strings"

// reservedResourcePrefix is the resource prefix kept for permissions that a
// namespace owner registers at run time. No init-time registration may use it,
// so a built-in permission and a run-time one can never share a name.
const reservedResourcePrefix = "ext."

// reservedPrefixError is panicked by Register, RegisterScope,
// RegisterRoleGrant and RegisterDuty when a permission's resource is inside
// reservedResourcePrefix. It is panicked rather than returned for the reason
// RegisterRoleGrant gives: it is a programmer error made at init time.
type reservedPrefixError struct {
	Permission Permission
}

// Error returns a human-readable description naming the refused permission.
func (e *reservedPrefixError) Error() string {
	return "permission: " + string(e.Permission) + " is inside the resource prefix " +
		reservedResourcePrefix + ", which is reserved for permissions registered at run time"
}

// inReservedPrefix reports whether p's resource is inside the reserved prefix.
func inReservedPrefix(p Permission) bool {
	return strings.HasPrefix(Resource(p), reservedResourcePrefix)
}

// assertNotReserved panics with *reservedPrefixError if any of perms is inside
// the reserved prefix. Callers run it before their first write, so a refused
// call leaves its registry unchanged.
func assertNotReserved(perms []Permission) {
	for _, p := range perms {
		if inReservedPrefix(p) {
			panic(&reservedPrefixError{Permission: p})
		}
	}
}
