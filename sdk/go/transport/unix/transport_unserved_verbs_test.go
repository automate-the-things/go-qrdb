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

package unix

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// unservedCalls are verbs whose service the default test server does not
// configure. Each returns the error and whether a non-nil result came back.
func unservedCalls(tr *Transport) map[string]func() (bool, error) {
	ctx := context.Background()
	return map[string]func() (bool, error){
		"VlogCreate": func() (bool, error) {
			r, err := tr.VlogCreate(ctx, &vlogwire.CreateRequest{})
			return r != nil, err
		},
		"VlogList": func() (bool, error) {
			r, err := tr.VlogList(ctx, &vlogwire.ListRequest{})
			return r != nil, err
		},
		"VlogAppend": func() (bool, error) {
			r, err := tr.VlogAppend(ctx, &vlogwire.AppendRequest{})
			return r != nil, err
		},
		"VlogGet": func() (bool, error) {
			r, err := tr.VlogGet(ctx, &vlogwire.GetRequest{})
			return r != nil, err
		},
		"VlogProveInclusion": func() (bool, error) {
			r, err := tr.VlogProveInclusion(ctx, &vlogwire.InclusionRequest{})
			return r != nil, err
		},
		"VlogProveConsistency": func() (bool, error) {
			r, err := tr.VlogProveConsistency(ctx, &vlogwire.ConsistencyRequest{})
			return r != nil, err
		},
		"VlogHead": func() (bool, error) {
			r, err := tr.VlogHead(ctx, &vlogwire.HeadRequest{})
			return r != nil, err
		},
		"VlogSignHead": func() (bool, error) {
			r, err := tr.VlogSignHead(ctx, &vlogwire.LogRequest{})
			return r != nil, err
		},
		"VlogWatchCreate": func() (bool, error) {
			r, err := tr.VlogWatchCreate(ctx, &vlogwire.WatchCreateRequest{})
			return r != nil, err
		},
		"VlogWatchList": func() (bool, error) {
			r, err := tr.VlogWatchList(ctx, &vlogwire.WatchListRequest{})
			return r != nil, err
		},
		"VlogWatchDelete": func() (bool, error) {
			r, err := tr.VlogWatchDelete(ctx, &vlogwire.WatchDeleteRequest{})
			return r != nil, err
		},
		"VlogCosign": func() (bool, error) {
			r, err := tr.VlogCosign(ctx, &vlogwire.CosignRequest{})
			return r != nil, err
		},
		"VlogAddCosignatures": func() (bool, error) {
			r, err := tr.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{})
			return r != nil, err
		},
		"VlogRotateKey": func() (bool, error) {
			r, err := tr.VlogRotateKey(ctx, &vlogwire.RotateKeyRequest{})
			return r != nil, err
		},
		"VlogExpireBodies": func() (bool, error) {
			r, err := tr.VlogExpireBodies(ctx, &vlogwire.ExpireRequest{})
			return r != nil, err
		},
		"ActivatePending": func() (bool, error) {
			r, err := tr.ActivatePending(ctx, 7)
			return r != nil, err
		},
		"ActivateWithCertBinding": func() (bool, error) {
			r, err := tr.ActivateWithCertBinding(ctx, 7, "thumb", 0)
			return r != nil, err
		},
		"GetUserByCertThumbprint": func() (bool, error) {
			r, err := tr.GetUserByCertThumbprint(ctx, "thumb")
			return r != nil, err
		},
		"RemoveCertBinding": func() (bool, error) {
			r, err := tr.RemoveCertBinding(ctx, 7, "thumb")
			return r != nil, err
		},
		"SetTenantRegistration": func() (bool, error) {
			r, err := tr.SetTenantRegistration(ctx, &transport.SetTenantRegistrationRequest{TenantID: "t1", Mode: "open"})
			return r != nil, err
		},
		"GetTenantRegistration": func() (bool, error) {
			r, err := tr.GetTenantRegistration(ctx, "t1")
			return r != nil, err
		},
	}
}

func TestTransport_UnservedVerbs_ServerRefusal(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	for name, call := range unservedCalls(tr) {
		t.Run(name, func(t *testing.T) {
			gotResult, err := call()
			if err == nil {
				t.Fatal("expected the server's refusal, got nil")
			}
			if errors.As(err, new(*transport.ClosedError)) {
				t.Fatalf("an open transport reported closed: %v", err)
			}
			if gotResult {
				t.Fatalf("a refused call returned a result with its error %v", err)
			}
		})
	}
}

func TestTransport_UnservedVerbs_Closed(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for name, call := range unservedCalls(tr) {
		t.Run(name, func(t *testing.T) {
			gotResult, err := call()
			if !errors.As(err, new(*transport.ClosedError)) {
				t.Fatalf("expected *transport.ClosedError, got %T: %v", err, err)
			}
			if gotResult {
				t.Fatal("a closed transport returned a result")
			}
		})
	}
}

func TestTransport_SetTenantRegistration_NilRequest(t *testing.T) {
	tr, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()

	got, err := tr.SetTenantRegistration(context.Background(), nil)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Method != "SetTenantRegistration" {
		t.Fatalf("expected a RequestError naming SetTenantRegistration, got %T: %v", err, err)
	}
	if !errors.As(err, new(*transport.NilRequestError)) || got != nil {
		t.Fatalf("SetTenantRegistration(nil) = %v, %v; want a NilRequestError and no result", got, err)
	}
}
