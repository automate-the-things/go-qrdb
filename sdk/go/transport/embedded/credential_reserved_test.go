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
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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

// reservedNameAuth is an auth chain over the built-in roles. A call carries
// its caller in its context.
func reservedNameAuth(t *testing.T) *authmw.AuthMiddleware {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System)
	return authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))
}

// reservedNameCall is one credential method that takes a name.
type reservedNameCall struct {
	method string
	call   func(ctx context.Context, tr *Transport, name string) error
}

// destroyed releases a value the test does not look at.
func destroyed(buf *secure.Buffer, err error) error {
	if buf != nil {
		buf.Destroy()
	}
	return err
}

// reservedNameCalls is every credential method that takes a name, in an order
// that succeeds as a whole on a credential with a migration conflict.
func reservedNameCalls() []reservedNameCall {
	return []reservedNameCall{
		{"ResolveMigrationConflict", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialResolveMigrationConflict(ctx, &transport.CredentialResolveMigrationConflictRequest{Name: name, Resolution: "discard"})
		}},
		{"RetrieveVersion", func(ctx context.Context, tr *Transport, name string) error {
			return destroyed(tr.CredentialRetrieveVersionBuffer(ctx, &transport.CredentialRetrieveVersionRequest{Name: name, Version: 1}))
		}},
		{"Submit", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialSubmit(ctx, &transport.CredentialSubmitRequest{Name: name, Value: []byte("v")})
		}},
		{"Store", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialStore(ctx, name, []byte("v"))
		}},
		{"Rotate", func(ctx context.Context, tr *Transport, name string) error {
			_, err := tr.CredentialRotate(ctx, &transport.CredentialRotateRequest{Name: name, NewValue: []byte("v2")})
			return err
		}},
		{"SetRotationPolicy", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialSetRotationPolicy(ctx, &transport.CredentialSetRotationPolicyRequest{Name: name, Enabled: true, Interval: "1h", RetainVersions: 1})
		}},
		{"RotationPolicy", func(ctx context.Context, tr *Transport, name string) error {
			_, err := tr.CredentialRotationPolicy(ctx, name)
			return err
		}},
		{"GCExpired", func(ctx context.Context, tr *Transport, name string) error {
			_, err := tr.CredentialGCExpired(ctx, &transport.CredentialGCRequest{Name: name})
			return err
		}},
		{"ListVersions", func(ctx context.Context, tr *Transport, name string) error {
			_, err := tr.CredentialListVersions(ctx, &transport.CredentialListVersionsRequest{Name: name})
			return err
		}},
		{"Retrieve", func(ctx context.Context, tr *Transport, name string) error {
			return destroyed(tr.CredentialRetrieveBuffer(ctx, name))
		}},
		{"SetMetadata", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialSetMetadata(ctx, &transport.CredentialSetMetadataRequest{Name: name, Metadata: map[string]string{"k": "v"}})
		}},
		{"Describe", func(ctx context.Context, tr *Transport, name string) error {
			_, err := tr.CredentialDescribe(ctx, &transport.CredentialDescribeRequest{Name: name})
			return err
		}},
		{"SoftDelete", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialSoftDelete(ctx, &transport.CredentialSoftDeleteRequest{Name: name})
		}},
		{"Undelete", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialUndelete(ctx, &transport.CredentialUndeleteRequest{Name: name})
		}},
		{"DestroyVersions", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialDestroyVersions(ctx, &transport.CredentialDestroyVersionsRequest{Name: name})
		}},
		{"Delete", func(ctx context.Context, tr *Transport, name string) error {
			return tr.CredentialDelete(ctx, name)
		}},
	}
}

// TestReservedCredentialNames_Embedded: over the embedded transport, with authorization on, every
// credential verb refuses a name the hosting program keeps to a caller who
// holds every credential permission, as the typed refusal that names the
// reservation, whether or not the name exists. The same verbs serve that caller
// on an ordinary name and refuse it to a caller without a role. The list and the
// migration conflicts leave the reserved name out.
func TestReservedCredentialNames_Embedded(t *testing.T) {
	tr := newExtTransport(t, WithCredentialService(reservedCredentialSvc(t)), WithAuthMiddleware(reservedNameAuth(t)))
	admin := ctxFor(authtest.AdminIdentity(tenantid.System, "root"))
	nobody := ctxFor(&auth.Identity{Subject: "nobody", TenantID: tenantid.System})
	for _, name := range []string{"app-key", "app-unknown"} {
		for _, c := range reservedNameCalls() {
			err := c.call(admin, tr, name)
			var refused *credentials.ReservedCredentialNameError
			if !errors.Is(err, credentials.ErrReservedCredentialName) || !errors.As(err, &refused) || refused.Name != name ||
				!strings.Contains(err.Error(), "is reserved for the hosting program") {
				t.Errorf("Credential%s(%q) = %v, want the reserved-name refusal", c.method, name, err)
			}
		}
	}
	list, err := tr.CredentialList(admin, &transport.CredentialListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(list.Names, []string{"db"}) {
		t.Errorf("list = %v, want only db", list.Names)
	}
	left, err := tr.CredentialMigrationConflicts(admin)
	if err != nil {
		t.Fatal(err)
	}
	if len(left.Conflicts) != 1 || left.Conflicts[0].Name != "db" {
		t.Errorf("migration conflicts = %v, want only db", left.Conflicts)
	}

	for _, c := range reservedNameCalls() {
		if err := c.call(nobody, tr, "db"); !errors.Is(err, auth.ErrUnauthorized) || errors.Is(err, credentials.ErrReservedCredentialName) {
			t.Errorf("Credential%s without a role = %v, want the refusal for the missing permission", c.method, err)
		}
	}
	for _, c := range reservedNameCalls() {
		if err := c.call(admin, tr, "db"); err != nil {
			t.Errorf("Credential%s on an ordinary name = %v, want success", c.method, err)
		}
	}
}
