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

package grpc

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestGRPCIssueDelegation_RoundTrip: the request crosses the wire and the
// server's answer, bound to the caller's tenant (t1), decodes back out.
func TestGRPCIssueDelegation_RoundTrip(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()

	got, err := tr.IssueDelegation(context.Background(), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get", "kv:put"}, CSRPEM: "csr-bytes", TTL: "15m",
	})
	if err != nil {
		t.Fatalf("IssueDelegation: %v", err)
	}
	// The fixture server runs no auth chain, so the call is the system
	// tenant's: the handler names the caller's tenant, never the request's.
	if got.TenantID != "system" || got.Principal != "billing" || !slices.Equal(got.Scope, []string{"kv:get", "kv:put"}) {
		t.Fatalf("response = %+v", got)
	}
}

// TestGRPCIssueDelegation_InvalidTTLIsARequestError: the server refuses an
// unparseable lifetime before the service sees it.
func TestGRPCIssueDelegation_InvalidTTLIsARequestError(t *testing.T) {
	addr, stop := startUserRoleCertServer(t)
	defer stop()
	tr, cleanup := connectUserTransport(t, addr)
	defer cleanup()

	_, err := tr.IssueDelegation(context.Background(), &transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get"}, CSRPEM: "csr-bytes", TTL: "soon",
	})
	var re *transport.RequestError
	if !errors.As(err, &re) {
		t.Fatalf("err = %v (%T); want a *transport.RequestError", err, err)
	}
}
