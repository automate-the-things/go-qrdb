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
	"errors"
	"log/slog"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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

// TestReservedCredentialNames_Embedded: over the embedded transport, every credential verb refuses
// a name the hosting program keeps as a permission denial, whether or not the
// name exists, and the list leaves it out. The server checks no permission,
// so the refusal is the name's.
func TestReservedCredentialNames_Embedded(t *testing.T) {
	ctx := context.Background()
	tr := newCredentialTransport(t, reservedCredentialSvc(t))
	for _, name := range []string{"app-key", "app-unknown"} {
		calls := map[string]error{
			"Store":                    tr.CredentialStore(ctx, name, []byte("v")),
			"Submit":                   tr.CredentialSubmit(ctx, &transport.CredentialSubmitRequest{Name: name, Value: []byte("v")}),
			"Delete":                   tr.CredentialDelete(ctx, name),
			"SetRotationPolicy":        tr.CredentialSetRotationPolicy(ctx, &transport.CredentialSetRotationPolicyRequest{Name: name, Enabled: true, Interval: "1h", RetainVersions: 1}),
			"ResolveMigrationConflict": tr.CredentialResolveMigrationConflict(ctx, &transport.CredentialResolveMigrationConflictRequest{Name: name, Resolution: "discard"}),
			"SoftDelete":               tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: name}),
			"Undelete":                 tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: name}),
			"DestroyVersions":          tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: name}),
			"SetMetadata":              tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"k": "v"}}),
		}
		_, calls["Retrieve"] = tr.CredentialRetrieveBuffer(ctx, name)
		_, calls["RetrieveVersion"] = tr.CredentialRetrieveVersionBuffer(ctx, &transport.CredentialRetrieveVersionRequest{Name: name, Version: 1})
		_, calls["Rotate"] = tr.CredentialRotate(ctx, &transport.CredentialRotateRequest{Name: name, NewValue: []byte("v2")})
		_, calls["RotationPolicy"] = tr.CredentialRotationPolicy(ctx, name)
		_, calls["ListVersions"] = tr.CredentialListVersions(ctx, &transport.CredentialListVersionsRequest{Name: name})
		_, calls["GCExpired"] = tr.CredentialGCExpired(ctx, &transport.CredentialGCRequest{Name: name})
		_, calls["Describe"] = tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: name})
		for verb, err := range calls {
			var refused *credentials.ReservedCredentialNameError
			if !errors.Is(err, credentials.ErrReservedCredentialName) || !errors.As(err, &refused) || refused.Name != name {
				t.Errorf("Credential%s(%q) = %v, want the reserved-name refusal", verb, name, err)
			}
		}
	}
	list, err := tr.CredentialList(ctx, &transport.CredentialListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(list.Names, []string{"db"}) {
		t.Errorf("list = %v, want only db", list.Names)
	}
}
