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

package auth

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// A delegation stands only while the records of the service principals it
// rests on do, and each presentation reads them again.
func TestVerifyDelegation_RestsOnItsRecords(t *testing.T) {
	const byName, makerID = delegTenant + "/" + delegPrincipal, "m1"
	held := delegation.Record{Tenant: delegTenant, ID: "h1"}
	systemHeld := delegation.Record{Tenant: tenantid.System, ID: "s1"}
	maker := delegation.Record{Tenant: delegTenant, ID: makerID}
	record := func(r delegation.Record, active bool) ServiceRecord {
		return ServiceRecord{TenantID: r.Tenant, PrincipalID: r.ID, Active: active}
	}
	for name, tc := range map[string]struct {
		holders []delegation.Record
		maker   delegation.Record
		records map[string]ServiceRecord
		reason  string
	}{
		"no record": {},
		"its holder and its maker are active": {
			holders: []delegation.Record{held}, maker: maker,
			records: map[string]ServiceRecord{byName: record(held, true), delegTenant + "/" + makerID: record(maker, true)},
		},
		"its holder is disabled": {
			holders: []delegation.Record{held},
			records: map[string]ServiceRecord{byName: record(held, false)}, reason: "is disabled",
		},
		"a holder it does not name is disabled": {
			records: map[string]ServiceRecord{byName: record(held, false)}, reason: "is disabled",
		},
		"its holder in the system tenant is disabled": {
			holders: []delegation.Record{systemHeld},
			records: map[string]ServiceRecord{tenantid.System + "/" + delegPrincipal: record(systemHeld, false)}, reason: "is disabled",
		},
		"its holder is gone": {holders: []delegation.Record{held}, reason: "is gone"},
		"another holds the name of its holder": {
			holders: []delegation.Record{held},
			records: map[string]ServiceRecord{byName: record(delegation.Record{Tenant: delegTenant, ID: "h2"}, true)}, reason: "is gone",
		},
		"its holder is another tenant's": {
			holders: []delegation.Record{{Tenant: "globex", ID: "g1"}},
			records: map[string]ServiceRecord{"globex/" + delegPrincipal: {TenantID: "globex", PrincipalID: "g1", Active: true}}, reason: "is gone",
		},
		"its maker is disabled": {
			maker:   maker,
			records: map[string]ServiceRecord{delegTenant + "/" + makerID: record(maker, false)}, reason: "that made it is disabled",
		},
		"its maker is gone": {maker: maker, reason: "that made it is disabled or gone"},
	} {
		t.Run(name, func(t *testing.T) {
			ca, caKey := testCA(t, "acme-login-ca")
			g := delegGrant()
			g.Holders, g.Maker = tc.holders, tc.maker
			leaf := delegLeaf(t, ca, caKey, delegLeafSpec{grant: g})
			a := delegAuthenticator(ca, WithServiceCredentials(&scriptedServices{records: tc.records}))
			id, err := a.VerifyDelegation(context.Background(), leaf.Raw)
			if tc.reason != "" {
				requireDelegRefused(t, err, tc.reason)
				return
			}
			if err != nil || id == nil {
				t.Fatalf("VerifyDelegation = %+v, %v; want it accepted", id, err)
			}
		})
	}
}

// Records that cannot be read are no verdict, and never let the call through.
func TestVerifyDelegation_UnreadableRecordsRefuse(t *testing.T) {
	ca, caKey := testCA(t, "acme-login-ca")
	leaf := delegLeaf(t, ca, caKey, delegLeafSpec{})
	a := delegAuthenticator(ca, WithServiceCredentials(&scriptedServices{err: errServiceRead}))
	id, err := a.VerifyDelegation(context.Background(), leaf.Raw)
	var unavailable *ServiceLoginUnavailableError
	if id != nil || !errors.As(err, &unavailable) || !errors.Is(err, errServiceRead) {
		t.Fatalf("VerifyDelegation = %+v, %v; want *ServiceLoginUnavailableError", id, err)
	}
	maker := delegation.Record{Tenant: delegTenant, ID: "m1"}
	if err := CheckDelegationMaker(t.Context(), &scriptedServices{err: errServiceRead}, maker); !errors.As(err, &unavailable) {
		t.Fatalf("CheckDelegationMaker = %v, want *ServiceLoginUnavailableError", err)
	}
}

// A node that reads no records cannot tell whether a named one stands.
func TestVerifyDelegation_NamedRecordsNeedAReader(t *testing.T) {
	ca, caKey := testCA(t, "acme-login-ca")
	g := delegGrant()
	g.Maker = delegation.Record{Tenant: delegTenant, ID: "m1"}
	leaf := delegLeaf(t, ca, caKey, delegLeafSpec{grant: g})
	_, err := delegAuthenticator(ca).VerifyDelegation(context.Background(), leaf.Raw)
	requireDelegRefused(t, err, "reads no service principal records")
}
