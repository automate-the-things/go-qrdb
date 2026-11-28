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

import (
	"testing"
	"time"
)

// SetCeremonyClockForTest replaces the clock TenantServiceContext measures
// its lifetime on until t ends, so expiry is tested without sleeping.
func SetCeremonyClockForTest(t testing.TB, now func() time.Time) {
	old := ceremonyNow
	ceremonyNow = now
	t.Cleanup(func() { ceremonyNow = old })
}

// TenantServiceContextLifetime exposes the fixed lifetime to the tests.
const TenantServiceContextLifetime = tenantServiceContextLifetime
