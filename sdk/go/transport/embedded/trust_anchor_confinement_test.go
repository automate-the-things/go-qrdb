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

package embedded

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTrustAnchors_AnotherTenantIsRefusedOverTheRealService: over the real
// enrolment service, a tenant acting on another tenant's anchors is refused
// for add, list and remove, and the other tenant's trust store is unchanged.
func TestTrustAnchors_AnotherTenantIsRefusedOverTheRealService(t *testing.T) {
	anchors := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
	tr := newAuthTransport(t, WithCertEnrollment(service.NewCertEnrollmentService(nil, nil, anchors)))
	globexPEM, err := certtest.NewCAPEM("globex-root")
	if err != nil {
		t.Fatal(err)
	}
	seeded, err := anchors.Add(context.Background(), "globex", globexPEM)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	rogue, err := certtest.NewCAPEM("rogue")
	if err != nil {
		t.Fatal(err)
	}
	acme := callerCtx("acme")

	_, err = tr.AddTrustAnchors(acme, &transport.AddTrustAnchorsRequest{TenantID: "globex", CertsPEM: string(rogue)})
	assertCrossTenantDenied(t, "add to globex", err)
	_, err = tr.ListTrustAnchors(acme, "globex")
	assertCrossTenantDenied(t, "list globex", err)
	err = tr.RemoveTrustAnchor(acme, "globex", seeded[0].Fingerprint)
	assertCrossTenantDenied(t, "remove from globex", err)

	left, err := anchors.List(context.Background(), "globex")
	if err != nil || len(left) != 1 || left[0].Fingerprint != seeded[0].Fingerprint {
		t.Fatalf("globex's anchors = %v, %v; want only the seeded one", left, err)
	}
	if _, err := tr.AddTrustAnchors(acme, &transport.AddTrustAnchorsRequest{CertsPEM: string(rogue)}); err != nil {
		t.Fatalf("acme adding to its own tenant: %v", err)
	}
}
