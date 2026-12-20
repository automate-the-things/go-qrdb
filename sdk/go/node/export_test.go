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

package node

import "testing"

// withoutFIPSFloor makes the node's FIPS 140-3 probe report off for one
// test, so the nodes it builds leave the cluster isolation floor where the
// config puts it. A FIPS-140 build raises the floor to strict
// (applyIsolationFloor), and a strict tenant refuses TenantServiceContext
// (owner ruling 1807 item 1); a test of the ceremony context on a
// non-strict tenant therefore runs as a non-FIPS build would, under the
// FIPS 140-3 CI leg as elsewhere. The package's tests do not run in
// parallel, so the override reaches no other test.
func withoutFIPSFloor(t *testing.T) {
	t.Helper()
	prev := fipsEnabled
	fipsEnabled = func() bool { return false }
	t.Cleanup(func() { fipsEnabled = prev })
}

// WithoutFIPSFloorForTest is withoutFIPSFloor for the package's external
// tests.
func WithoutFIPSFloorForTest(t *testing.T) {
	t.Helper()
	withoutFIPSFloor(t)
}
