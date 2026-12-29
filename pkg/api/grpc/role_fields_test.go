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
	"maps"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
)

// roleFields are the descriptive fields a role answer is expected to carry.
type roleFields struct {
	attributes, metadata     map[string]string
	displayName, description string
}

func checkRoleFields(t *testing.T, where string, got *pb.RoleResponse, want roleFields) {
	t.Helper()
	if !maps.Equal(got.GetAttributes(), want.attributes) {
		t.Errorf("%s: attributes = %v, want %v", where, got.GetAttributes(), want.attributes)
	}
	if !maps.Equal(got.GetMetadata(), want.metadata) {
		t.Errorf("%s: metadata = %v, want %v", where, got.GetMetadata(), want.metadata)
	}
	if got.GetDisplayName() != want.displayName {
		t.Errorf("%s: display_name = %q, want %q", where, got.GetDisplayName(), want.displayName)
	}
	if got.GetDescription() != want.description {
		t.Errorf("%s: description = %q, want %q", where, got.GetDescription(), want.description)
	}
}

// TestRoleFields_GRPC_RoundTrip carries the descriptive fields through create,
// update and every read of the gRPC surface, over a real role store.
func TestRoleFields_GRPC_RoundTrip(t *testing.T) {
	roles, err := role.NewStore(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	client, cleanup := startTestServerFull(t, WithRoleService(roles))
	defer cleanup()
	ctx := context.Background()

	const tenantID, id = "acme", "role-1"
	perms := []string{permission.RolesRead.String()}
	name := "reviewer"

	// checkReads asserts the stored record through get, get by name and list.
	checkReads := func(t *testing.T, want roleFields) {
		t.Helper()
		got, err := client.GetRole(ctx, &pb.GetRoleRequest{Id: id})
		if err != nil {
			t.Fatalf("GetRole: %v", err)
		}
		checkRoleFields(t, "get", got, want)
		got, err = client.GetRoleByName(ctx, &pb.GetRoleByNameRequest{TenantId: tenantID, Name: name})
		if err != nil {
			t.Fatalf("GetRoleByName: %v", err)
		}
		checkRoleFields(t, "get by name", got, want)
		list, err := client.ListRoles(ctx, &pb.ListRolesRequest{TenantId: tenantID})
		if err != nil {
			t.Fatalf("ListRoles: %v", err)
		}
		if len(list.GetRoles()) != 1 {
			t.Fatalf("ListRoles returned %d roles, want 1", len(list.GetRoles()))
		}
		checkRoleFields(t, "list", list.GetRoles()[0], want)
	}

	want := roleFields{
		attributes:  map[string]string{"Cost Center": "42", "region": "eu"},
		metadata:    map[string]string{"owner": "iam"},
		displayName: "Auditor",
		description: "Reads the roles.",
	}
	created, err := client.CreateRole(ctx, &pb.CreateRoleRequest{
		Id: id, TenantId: tenantID, Name: name, Permissions: perms,
		Attributes: want.attributes, Metadata: want.metadata,
		DisplayName: want.displayName, Description: want.description,
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	checkRoleFields(t, "create", created, want)
	checkReads(t, want)

	steps := []struct {
		name string
		req  *pb.UpdateRoleProtoRequest
		want roleFields
	}{
		{
			name: "a rename leaves the fields alone",
			req:  &pb.UpdateRoleProtoRequest{Name: "reviewer-2"},
			want: want,
		},
		{
			name: "a map without its flag is not named",
			req: &pb.UpdateRoleProtoRequest{
				Attributes: map[string]string{"x": "y"}, Metadata: map[string]string{"x": "y"},
			},
			want: want,
		},
		{
			name: "a named field is replaced whole and the others stay",
			req: &pb.UpdateRoleProtoRequest{
				Attributes: map[string]string{"region": "us"}, HasAttributes: true,
				DisplayName: new("Audit"),
			},
			want: roleFields{
				attributes: map[string]string{"region": "us"}, metadata: want.metadata,
				displayName: "Audit", description: want.description,
			},
		},
		{
			name: "the other two are replaced whole",
			req: &pb.UpdateRoleProtoRequest{
				Metadata: map[string]string{"team": "sec"}, HasMetadata: true,
				Description: new("Audits."),
			},
			want: roleFields{
				attributes: map[string]string{"region": "us"}, metadata: map[string]string{"team": "sec"},
				displayName: "Audit", description: "Audits.",
			},
		},
		{
			name: "empty values clear",
			req: &pb.UpdateRoleProtoRequest{
				HasAttributes: true, HasMetadata: true, DisplayName: new(""), Description: new(""),
			},
			want: roleFields{},
		},
		{
			name: "cleared fields are set again",
			req: &pb.UpdateRoleProtoRequest{
				Attributes: want.attributes, HasAttributes: true,
				Metadata: want.metadata, HasMetadata: true,
				DisplayName: &want.displayName, Description: &want.description,
			},
			want: want,
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			step.req.Id = id
			updated, err := client.UpdateRole(ctx, step.req)
			if err != nil {
				t.Fatalf("UpdateRole: %v", err)
			}
			if step.req.Name != "" {
				name = step.req.Name
			}
			checkRoleFields(t, "update", updated, step.want)
			checkReads(t, step.want)
		})
	}

	long := strings.Repeat("x", 1025)
	refused := []struct {
		name   string
		create *pb.CreateRoleRequest
		update *pb.UpdateRoleProtoRequest
	}{
		{
			"attributes",
			&pb.CreateRoleRequest{Attributes: map[string]string{"k": long}},
			&pb.UpdateRoleProtoRequest{Attributes: map[string]string{"k": long}, HasAttributes: true},
		},
		{
			"display name",
			&pb.CreateRoleRequest{DisplayName: long},
			&pb.UpdateRoleProtoRequest{DisplayName: &long},
		},
		{
			"description",
			&pb.CreateRoleRequest{Description: long},
			&pb.UpdateRoleProtoRequest{Description: &long},
		},
		{
			"metadata",
			&pb.CreateRoleRequest{Metadata: map[string]string{"k": long}},
			&pb.UpdateRoleProtoRequest{Metadata: map[string]string{"k": long}, HasMetadata: true},
		},
	}
	for _, tc := range refused {
		t.Run("over the limit: "+tc.name, func(t *testing.T) {
			tc.create.TenantId, tc.create.Name, tc.create.Permissions = tenantID, "refused", perms
			if _, err := client.CreateRole(ctx, tc.create); status.Code(err) != codes.InvalidArgument {
				t.Errorf("CreateRole = %v, want InvalidArgument", err)
			}
			tc.update.Id = id
			if _, err := client.UpdateRole(ctx, tc.update); status.Code(err) != codes.InvalidArgument {
				t.Errorf("UpdateRole = %v, want InvalidArgument", err)
			}
			// The one role listed is unchanged: neither request wrote anything.
			checkReads(t, want)
		})
	}
}
