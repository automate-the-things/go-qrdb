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
			r, err := tr.VlogHead(ctx, &vlogwire.LogRequest{})
			return r != nil, err
		},
		"VlogSignHead": func() (bool, error) {
			r, err := tr.VlogSignHead(ctx, &vlogwire.LogRequest{})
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
