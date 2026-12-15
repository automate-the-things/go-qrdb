// Copyright 2026 Jeremy Hahn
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

// alsoGrantedBy names, for a permission an operation is declared with, the
// other permissions that admit a caller to that operation too.
//
// AdminCapabilities is also granted by UsersCreate: the Go SDK reads the
// capability report before it sends a pending-user TTL, and sends the TTL
// only when the report lists the pending-user-ttl feature (clause (5) of
// docs/SPEC.md, docs/rolling-upgrades/engineering.md). A provisioner who may
// create users must be able to read that signal, or its TTL create is refused
// before it is sent. The report is the node's compile-time feature set and
// the cluster's activated gated features; it carries no tenant data.
var alsoGrantedBy = map[Permission][]Permission{
	AdminCapabilities: {UsersCreate},
}

// AlsoGrantedBy returns the permissions other than p itself that also admit a
// caller to an operation declared with p, or nil. The authorization layer
// (pkg/auth/middleware) tries them, in order, only after p itself is refused
// on permissions; the result must not be modified.
func AlsoGrantedBy(p Permission) []Permission {
	return alsoGrantedBy[p]
}
