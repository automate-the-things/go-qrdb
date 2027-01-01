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
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db, each with a copy from
// an earlier layout that waits for a migration decision.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	var core *credentials.CredentialService
	// The second node finds the first one's records and keeps its own copies.
	for _, value := range []string{"replicated", "kept"} {
		legacy := seal.NewMemoryBackend()
		for _, name := range []string{"app-key", "db"} {
			if err := legacy.Put(ctx, "credentials/"+name, []byte(value)); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		core, err = credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, nil,
			slog.New(slog.DiscardHandler), credentials.WithLegacyStore(legacy), credentials.WithReservedPrefixes("app-"))
		if err != nil {
			t.Fatal(err)
		}
		if err := core.BindStore(ctx, store); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// reservedNameAuth is an auth chain over the built-in roles that authenticates
// every call as the returned caller, at first the system tenant's
// administrator, who holds every credential permission.
func reservedNameAuth(t *testing.T) (*authmw.AuthMiddleware, *authtest.FixedAuthenticator) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System)
	caller := authtest.NewFixedAuthenticator(authtest.AdminIdentity(tenantid.System, "root"))
	return authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
		authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), caller
}

// reservedNameCall is one credential method that takes a name.
type reservedNameCall struct {
	method string
	req    proto.Message
}

// reservedNameCalls is every credential method that takes a name, in an order
// that succeeds as a whole on a credential with a migration conflict.
func reservedNameCalls(name string) []reservedNameCall {
	return []reservedNameCall{
		{"ResolveMigrationConflict", &pb.CredentialResolveMigrationConflictRequest{Name: name, Resolution: "discard"}},
		{"RetrieveVersion", &pb.CredentialRetrieveVersionRequest{Name: name, Version: 1}},
		{"Submit", &pb.CredentialSubmitRequest{Name: name, Value: []byte("v")}},
		{"Store", &pb.CredentialStoreRequest{Name: name, Value: []byte("v")}},
		{"Rotate", &pb.CredentialRotateRequest{Name: name, NewValue: []byte("v2")}},
		{"SetRotationPolicy", &pb.CredentialSetRotationPolicyRequest{Name: name, Enabled: true, Interval: "1h", RetainVersions: 1}},
		{"RotationPolicy", &pb.CredentialRotationPolicyRequest{Name: name}},
		{"GCExpired", &pb.CredentialGCRequest{Name: name}},
		{"ListVersions", &pb.CredentialListVersionsRequest{Name: name}},
		{"Retrieve", &pb.CredentialRetrieveRequest{Name: name}},
		{"SetMetadata", &pb.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"k": "v"}}},
		{"Describe", &pb.CredentialDescribeRequest{Name: name}},
		{"SoftDelete", &pb.CredentialSoftDeleteRequest{Name: name}},
		{"Undelete", &pb.CredentialUndeleteRequest{Name: name}},
		{"DestroyVersions", &pb.CredentialDestroyVersionsRequest{Name: name}},
		{"Delete", &pb.CredentialDeleteRequest{Name: name}},
	}
}

// TestReservedCredentialNames_GRPC: over gRPC, with authorization on, every
// credential verb refuses a name the hosting program keeps to a caller who
// holds every credential permission, as a permission denial that names the
// reservation, whether or not the name exists. The same verbs serve that caller
// on an ordinary name and refuse it to a caller without a role. The list and the
// migration conflicts leave the reserved name out.
func TestReservedCredentialNames_GRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	mw, caller := reservedNameAuth(t)
	tlsCfg := testServerTLSConfig(t)
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithTLS(tlsCfg), WithCredentialService(reservedCredentialSvc(t)), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(testClientCreds(t, tlsCfg)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewQRDBServiceClient(conn)
	call := func(method string, req proto.Message) (proto.Message, error) {
		out := reflect.ValueOf(client).MethodByName("Credential" + method).Call([]reflect.Value{
			reflect.ValueOf(ctx), reflect.ValueOf(req),
		})
		err, _ := out[1].Interface().(error)
		reply, _ := out[0].Interface().(proto.Message)
		return reply, err
	}
	const reserved = "is reserved for the hosting program"
	for _, name := range []string{"app-key", "app-unknown"} {
		for _, c := range reservedNameCalls(name) {
			_, err := call(c.method, c.req)
			if text := status.Convert(err).Message(); status.Code(err) != codes.PermissionDenied || !strings.Contains(text, name) || !strings.Contains(text, reserved) {
				t.Errorf("Credential%s(%q) = %v, want PermissionDenied naming the reservation", c.method, name, err)
			}
		}
	}
	reply, err := call("List", &pb.CredentialListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if names := reply.(*pb.CredentialListResponse).GetNames(); !slices.Equal(names, []string{"db"}) {
		t.Errorf("list = %v, want only db", names)
	}
	reply, err = call("MigrationConflicts", &pb.CredentialMigrationConflictsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if conflicts := reply.(*pb.CredentialMigrationConflictsResponse).GetConflicts(); len(conflicts) != 1 || conflicts[0].GetName() != "db" {
		t.Errorf("migration conflicts = %v, want only db", conflicts)
	}

	caller.Set(&auth.Identity{Subject: "nobody", TenantID: tenantid.System})
	for _, c := range reservedNameCalls("db") {
		if _, err := call(c.method, c.req); status.Code(err) != codes.PermissionDenied || strings.Contains(err.Error(), reserved) {
			t.Errorf("Credential%s without a role = %v, want PermissionDenied for the missing permission", c.method, err)
		}
	}
	caller.Set(authtest.AdminIdentity(tenantid.System, "root"))
	for _, c := range reservedNameCalls("db") {
		if _, err := call(c.method, c.req); err != nil {
			t.Errorf("Credential%s on an ordinary name = %v, want success", c.method, err)
		}
	}
}
