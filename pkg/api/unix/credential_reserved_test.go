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
	"log/slog"
	"reflect"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	core, err := credentials.NewCredentialService(nil, nil, slog.New(slog.DiscardHandler), credentials.WithReservedPrefixes("app-"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"app-key", "db"} {
		if err := core.StoreCredential(context.Background(), name, []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// reservedCredentialRequests is every credential method that takes a name,
// with a request valid in all but its reserved name.
func reservedCredentialRequests(name string) map[string]proto.Message {
	return map[string]proto.Message{
		"Store":                    &pb.CredentialStoreRequest{Name: name, Value: []byte("v")},
		"Retrieve":                 &pb.CredentialRetrieveRequest{Name: name},
		"Submit":                   &pb.CredentialSubmitRequest{Name: name, Value: []byte("v")},
		"Delete":                   &pb.CredentialDeleteRequest{Name: name},
		"Rotate":                   &pb.CredentialRotateRequest{Name: name, NewValue: []byte("v2")},
		"RetrieveVersion":          &pb.CredentialRetrieveVersionRequest{Name: name, Version: 1},
		"ListVersions":             &pb.CredentialListVersionsRequest{Name: name},
		"GCExpired":                &pb.CredentialGCRequest{Name: name},
		"SetRotationPolicy":        &pb.CredentialSetRotationPolicyRequest{Name: name, Enabled: true, Interval: "1h", RetainVersions: 1},
		"RotationPolicy":           &pb.CredentialRotationPolicyRequest{Name: name},
		"ResolveMigrationConflict": &pb.CredentialResolveMigrationConflictRequest{Name: name, Resolution: "discard"},
		"SoftDelete":               &pb.CredentialSoftDeleteRequest{Name: name},
		"Undelete":                 &pb.CredentialUndeleteRequest{Name: name},
		"DestroyVersions":          &pb.CredentialDestroyVersionsRequest{Name: name},
		"SetMetadata":              &pb.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"k": "v"}},
		"Describe":                 &pb.CredentialDescribeRequest{Name: name},
	}
}

// TestReservedCredentialNames_Unix: over the Unix socket, every credential verb refuses
// a name the hosting program keeps as a permission denial, whether or not the
// name exists, and the list leaves it out. The server checks no permission,
// so the refusal is the name's.
func TestReservedCredentialNames_Unix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := credentialClientOverSocket(t, reservedCredentialSvc(t))
	call := func(method string, req proto.Message) (proto.Message, error) {
		out := reflect.ValueOf(client).MethodByName("Credential" + method).Call([]reflect.Value{
			reflect.ValueOf(ctx), reflect.ValueOf(req),
		})
		err, _ := out[1].Interface().(error)
		reply, _ := out[0].Interface().(proto.Message)
		return reply, err
	}
	for _, name := range []string{"app-key", "app-unknown"} {
		for method, req := range reservedCredentialRequests(name) {
			if _, err := call(method, req); status.Code(err) != codes.PermissionDenied {
				t.Errorf("Credential%s(%q) = %v, want PermissionDenied", method, name, err)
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
}
