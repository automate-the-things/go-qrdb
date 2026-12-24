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

package errclass

import (
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// TestClassify_TenantAgentBuiltInRole pins the class of the tenant-agent's
// refused built-in role assign and unassign (row #1877, slice 3, ruling
// 1876, item 436 (c)): a permission denial on every transport, bare or
// wrapped by a transport.
func TestClassify_TenantAgentBuiltInRole(t *testing.T) {
	for _, op := range []string{"assigned", "unassigned"} {
		bare := &role.TenantAgentBuiltInRoleError{RoleID: "role-acme-admin", TenantID: "acme", Op: op}
		for _, err := range []error{bare, fmt.Errorf("roles: %w", bare)} {
			if got := Classify(err); got != PermissionDenied {
				t.Errorf("Classify(%T %v) = %v, want %v", err, err, got, PermissionDenied)
			}
		}
	}
}
