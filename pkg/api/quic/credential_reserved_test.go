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

package quic

import (
	"context"
	"crypto/tls"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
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

// TestReservedCredentialNames_QUIC: over QUIC, with authorization on, every
// credential verb refuses a name the hosting program keeps to a caller who
// holds every credential permission, as a permission denial that names the
// reservation, whether or not the name exists. The same verbs serve that caller
// on an ordinary name and refuse it to a caller without a role. The list and the
// migration conflicts leave the reserved name out.
func TestReservedCredentialNames_QUIC(t *testing.T) {
	mw, caller := reservedNameAuth(t)
	// The server refuses a connection without a client certificate before the
	// authenticator is consulted.
	serverCfg, clientCfg := generateCredentialE2ETLS(t)
	serverCfg.ClientAuth = tls.RequireAnyClientCert
	clientCfg.Certificates = serverCfg.Certificates
	srv := NewServer(nil, nil, "127.0.0.1:0",
		WithTLS(serverCfg), WithCredentialService(reservedCredentialSvc(t)), WithAuthMiddleware(mw))
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	call := func(method string, req proto.Message) (uint16, []byte) {
		payload, err := proto.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		return credentialE2ERoundTrip(t, srv.Addr(), clientCfg, "credential."+method, payload)
	}
	// refusal is the status of a call and, when it failed, the text of its
	// error payload.
	refusal := func(c reservedNameCall) (uint16, string) {
		status, payload := call(c.method, c.req)
		if status == wire.StatusOK {
			return status, ""
		}
		failure, err := wire.DecodeErrorPayload(payload)
		if err != nil {
			t.Fatalf("credential.%s = status %d with no error payload: %v", c.method, status, err)
		}
		return status, failure.Message
	}
	const reserved = "is reserved for the hosting program"
	for _, name := range []string{"app-key", "app-unknown"} {
		for _, c := range reservedNameCalls(name) {
			if status, text := refusal(c); status != wire.StatusPermissionDenied || !strings.Contains(text, name) || !strings.Contains(text, reserved) {
				t.Errorf("credential.%s(%q) = status %d %q, want permission denied naming the reservation", c.method, name, status, text)
			}
		}
	}
	status, payload := call("List", &pb.CredentialListRequest{})
	var list pb.CredentialListResponse
	if err := proto.Unmarshal(payload, &list); status != wire.StatusOK || err != nil || !slices.Equal(list.GetNames(), []string{"db"}) {
		t.Errorf("list = status %d, %v, %v; want only db", status, list.GetNames(), err)
	}
	status, payload = call("MigrationConflicts", &pb.CredentialMigrationConflictsRequest{})
	var conflicts pb.CredentialMigrationConflictsResponse
	if err := proto.Unmarshal(payload, &conflicts); status != wire.StatusOK || err != nil ||
		len(conflicts.GetConflicts()) != 1 || conflicts.GetConflicts()[0].GetName() != "db" {
		t.Errorf("migration conflicts = status %d, %v, %v; want only db", status, conflicts.GetConflicts(), err)
	}

	caller.Set(&auth.Identity{Subject: "nobody", TenantID: tenantid.System})
	for _, c := range reservedNameCalls("db") {
		if status, text := refusal(c); status != wire.StatusPermissionDenied || strings.Contains(text, reserved) {
			t.Errorf("credential.%s without a role = status %d %q, want permission denied for the missing permission", c.method, status, text)
		}
	}
	caller.Set(authtest.AdminIdentity(tenantid.System, "root"))
	for _, c := range reservedNameCalls("db") {
		if status, text := refusal(c); status != wire.StatusOK {
			t.Errorf("credential.%s on an ordinary name = status %d %q, want success", c.method, status, text)
		}
	}
}
