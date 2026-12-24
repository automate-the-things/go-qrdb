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

package delegation

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

// The DelegationGrant golden fixture is the DER value of the certificate
// extension the current encoder writes for goldenGrant. Issued certificates
// carry it, so a release must keep reading every version it wrote.
const (
	grantFormat       = "delegation-grant"
	grantVersionConst = "delegation.Version"
)

var goldenGrant = Grant{
	Tenant:    "acme",
	Principal: "svc-billing",
	Scope:     []string{"kv:read", "kv:write"},
}

// TestDelegationGrantGolden_Current guards the bytes a DelegationGrant
// extension is written with at Version.
func TestDelegationGrantGolden_Current(t *testing.T) {
	ext, err := goldenGrant.Extension()
	if err != nil {
		t.Fatalf("Extension: %v", err)
	}
	formatgolden.Current(t, grantFormat, grantVersionConst, Version, "der", ext.Value)
}

// TestDelegationGrantGolden_Fixtures reads every checked-in DelegationGrant
// fixture with current code.
func TestDelegationGrantGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, grantFormat) {
		g, err := parse(f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, grantFormat, grantVersionConst, f, err)
		}
		formatgolden.Field(t, grantFormat, grantVersionConst, f, "tenant", g.Tenant, goldenGrant.Tenant)
		formatgolden.Field(t, grantFormat, grantVersionConst, f, "principal", g.Principal, goldenGrant.Principal)
		formatgolden.Field(t, grantFormat, grantVersionConst, f, "scope", strings.Join(g.Scope, ","), strings.Join(goldenGrant.Scope, ","))
	}
}
