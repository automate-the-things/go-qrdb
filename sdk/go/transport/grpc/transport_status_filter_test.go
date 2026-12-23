// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpc

import (
	"context"
	"errors"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// olderTenantListClient is a base-version server: it predates the
// TenantListRequest.status filter, drops it and answers every tenant.
type olderTenantListClient struct {
	pb.QRDBServiceClient
}

func (olderTenantListClient) TenantList(context.Context, *pb.TenantListRequest, ...googlegrpc.CallOption) (*pb.TenantListResponse, error) {
	return &pb.TenantListResponse{Tenants: []*pb.TenantResponse{
		{Id: "t-active", Name: "a", Status: "active"},
		{Id: "t-suspended", Name: "s", Status: "suspended"},
	}}, nil
}

// TestGRPCListTenants_OlderServerIgnoresStatus: a filtered list against an
// older server fails with *CapabilityUnsupportedError and no tenants; an
// unfiltered list still succeeds.
func TestGRPCListTenants_OlderServerIgnoresStatus(t *testing.T) {
	tr := &Transport{config: &transport.Config{}, client: olderTenantListClient{}}

	resp, err := tr.ListTenants(context.Background(), &transport.ListTenantsRequest{Status: transport.TenantStatusSuspended})
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) || resp != nil {
		t.Fatalf("ListTenants(status=suspended) on an older server = %+v, %v; want nil, CapabilityUnsupportedError", resp, err)
	}

	resp, err = tr.ListTenants(context.Background(), nil)
	if err != nil || len(resp.Tenants) != 2 {
		t.Fatalf("unfiltered ListTenants on an older server = %+v, %v; want 2 tenants", resp, err)
	}
}

// placementPolicyClient answers the placement policy RPCs with what the test
// sets, and records the requests it was sent.
type placementPolicyClient struct {
	pb.QRDBServiceClient
	resp   *pb.TenantPlacementPolicyResponse
	err    error
	setReq *pb.SetTenantPlacementPolicyRequest
	getReq *pb.GetTenantPlacementPolicyRequest
}

func (c *placementPolicyClient) SetTenantPlacementPolicy(_ context.Context, in *pb.SetTenantPlacementPolicyRequest, _ ...googlegrpc.CallOption) (*pb.TenantPlacementPolicyResponse, error) {
	c.setReq = in
	return c.resp, c.err
}

func (c *placementPolicyClient) GetTenantPlacementPolicy(_ context.Context, in *pb.GetTenantPlacementPolicyRequest, _ ...googlegrpc.CallOption) (*pb.TenantPlacementPolicyResponse, error) {
	c.getReq = in
	return c.resp, c.err
}

// TestGRPCTenantPlacementPolicy_Set: a closed transport and a malformed
// request are refused before the wire; the node's answer and its errors are
// carried back typed.
func TestGRPCTenantPlacementPolicy_Set(t *testing.T) {
	ctx := context.Background()
	policy := []byte(`{"tenant":"acme","epoch":1}`)
	req := &transport.SetTenantPlacementPolicyRequest{TenantID: "acme", Policy: policy}

	t.Run("closed", func(t *testing.T) {
		client := &placementPolicyClient{}
		tr := &Transport{config: &transport.Config{}, client: client}
		tr.closed.Store(true)
		var ce *transport.ClosedError
		if _, err := tr.SetTenantPlacementPolicy(ctx, req); !errors.As(err, &ce) || client.setReq != nil {
			t.Fatalf("got %v (sent %v), want *ClosedError and nothing sent", err, client.setReq)
		}
	})
	t.Run("malformed request", func(t *testing.T) {
		client := &placementPolicyClient{}
		tr := &Transport{config: &transport.Config{}, client: client}
		_, err := tr.SetTenantPlacementPolicy(ctx, &transport.SetTenantPlacementPolicyRequest{TenantID: "other", Policy: policy})
		var re *transport.RequestError
		var mismatch *transport.PlacementPolicyTenantMismatchError
		if !errors.As(err, &re) || re.Method != "SetTenantPlacementPolicy" || !errors.As(err, &mismatch) || client.setReq != nil {
			t.Fatalf("got %v, want a RequestError wrapping the tenant mismatch and nothing sent", err)
		}
	})
	t.Run("node refuses", func(t *testing.T) {
		tr := &Transport{config: &transport.Config{}, client: &placementPolicyClient{err: status.Error(codes.Unimplemented, "no placement")}}
		var unsupported *transport.CapabilityUnsupportedError
		if _, err := tr.SetTenantPlacementPolicy(ctx, req); !errors.As(err, &unsupported) {
			t.Fatalf("got %v, want *CapabilityUnsupportedError", err)
		}
	})
	t.Run("recorded", func(t *testing.T) {
		client := &placementPolicyClient{resp: &pb.TenantPlacementPolicyResponse{Found: true, Policy: policy}}
		tr := &Transport{config: &transport.Config{}, client: client}
		got, err := tr.SetTenantPlacementPolicy(ctx, req)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if string(client.setReq.GetPolicy()) != string(policy) {
			t.Fatalf("sent %q, want the request's policy", client.setReq.GetPolicy())
		}
		if got.TenantID != "acme" || !got.Found || string(got.Policy) != string(policy) {
			t.Fatalf("answer %+v, want acme's recorded policy", got)
		}
	})
}

// TestGRPCTenantPlacementPolicy_Get: a closed transport sends nothing; found
// and not found answers and a failed call come back as such.
func TestGRPCTenantPlacementPolicy_Get(t *testing.T) {
	ctx := context.Background()

	t.Run("closed", func(t *testing.T) {
		client := &placementPolicyClient{}
		tr := &Transport{config: &transport.Config{}, client: client}
		tr.closed.Store(true)
		var ce *transport.ClosedError
		if _, err := tr.GetTenantPlacementPolicy(ctx, "acme"); !errors.As(err, &ce) || client.getReq != nil {
			t.Fatalf("got %v, want *ClosedError and nothing sent", err)
		}
	})
	t.Run("call fails", func(t *testing.T) {
		tr := &Transport{config: &transport.Config{}, client: &placementPolicyClient{err: errors.New("connection reset")}}
		var re *transport.RequestError
		if _, err := tr.GetTenantPlacementPolicy(ctx, "acme"); !errors.As(err, &re) || re.Method != "GetTenantPlacementPolicy" {
			t.Fatalf("got %v, want a RequestError naming GetTenantPlacementPolicy", err)
		}
	})
	t.Run("none", func(t *testing.T) {
		client := &placementPolicyClient{resp: &pb.TenantPlacementPolicyResponse{}}
		tr := &Transport{config: &transport.Config{}, client: client}
		got, err := tr.GetTenantPlacementPolicy(ctx, "acme")
		if err != nil || got.TenantID != "acme" || got.Found || len(got.Policy) != 0 || client.getReq.GetTenantId() != "acme" {
			t.Fatalf("got %+v, %v; want acme not found", got, err)
		}
	})
	t.Run("found", func(t *testing.T) {
		policy := []byte(`{"tenant":"acme","epoch":2}`)
		tr := &Transport{config: &transport.Config{}, client: &placementPolicyClient{resp: &pb.TenantPlacementPolicyResponse{Found: true, Policy: policy}}}
		got, err := tr.GetTenantPlacementPolicy(ctx, "acme")
		if err != nil || !got.Found || string(got.Policy) != string(policy) {
			t.Fatalf("got %+v, %v; want acme's policy", got, err)
		}
	})
}
