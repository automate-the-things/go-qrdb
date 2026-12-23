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
