// Copyright (c) 2026 Jeremy Hahn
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

package embedded

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestCeremonyGate_OnlyCeremonyOperations pins the gate: a ceremony identity
// reaches exactly read-by-id, read-by-email, ActivatePending and
// ActivateWithCertBinding, and every other *Transport method -- each user,
// role and tenant operation, UpdateUser and EnableUser included -- is refused
// whatever it holds; any other identity is not narrowed by it.
func TestCeremonyGate_OnlyCeremonyOperations(t *testing.T) {
	want := map[string]permission.Permission{
		"GetUser":                 permission.UsersRead,
		"GetUserByEmail":          permission.UsersRead,
		"ActivatePending":         permission.UsersEnable,
		"ActivateWithCertBinding": permission.UsersAddCertBinding,
		"RecordLogin":             permission.UsersUpdate,
	}
	if !reflect.DeepEqual(ceremonyOperations, want) {
		t.Fatalf("ceremonyOperations = %v; want exactly %v", ceremonyOperations, want)
	}
	perms := []string{string(permission.UsersRead), string(permission.UsersUpdate), string(permission.UsersEnable),
		string(permission.UsersDelete), string(permission.UsersAddCertBinding)}
	ceremony := auth.WithIdentity(context.Background(), auth.NewTenantServiceCeremony("xkms", "acme", perms))
	delegated := auth.WithIdentity(context.Background(), auth.NewServicePrincipal("xkms", "acme", perms))

	typ := reflect.TypeOf(&Transport{})
	refusedCount := 0
	for i := 0; i < typ.NumMethod(); i++ {
		method := typ.Method(i).Name
		err := ceremonyGate(ceremony, method)
		if _, ok := want[method]; ok {
			if err != nil {
				t.Errorf("ceremonyGate(%s) = %v; want admitted", method, err)
			}
			continue
		}
		refusedCount++
		var refused *auth.CeremonyOperationRefusedError
		if !errors.As(err, &refused) || refused.Method != method || !errors.Is(err, auth.ErrCeremonyOperationRefused) {
			t.Errorf("ceremonyGate(%s) = %v; want *CeremonyOperationRefusedError", method, err)
		}
		if err := ceremonyGate(delegated, method); err != nil {
			t.Errorf("ceremonyGate(%s) on a non-ceremony identity = %v; want not narrowed", method, err)
		}
	}
	// Every user-service write the ceremony set leaves out, named so a
	// rename cannot drop one from the reflection sweep unnoticed.
	for _, method := range []string{"UpdateUser", "EnableUser", "DisableUser", "SuspendUser", "UnsuspendUser",
		"DeleteUser", "CreateUser", "ListUsers", "GetUserByUsername", "GetUserByCertThumbprint",
		"AddCertBinding", "RemoveCertBinding", "AssignRole", "UnassignRole", "CreateRole", "UpdateTenant"} {
		if _, ok := typ.MethodByName(method); !ok {
			t.Errorf("(*Transport).%s no longer exists; update the ceremony refusal list", method)
		}
		if ceremonyGate(ceremony, method) == nil {
			t.Errorf("ceremonyGate(%s) admitted a ceremony identity", method)
		}
	}
	if refusedCount == 0 {
		t.Fatal("no method was refused")
	}
	if err := ceremonyGate(context.Background(), "UpdateUser"); err != nil {
		t.Errorf("ceremonyGate without an identity = %v; want nil", err)
	}
}

// TestCeremonyGate_RequiresTheIntersectedGrant pins the gate to the ceremony
// identity's own permissions (the service principal's grants intersected
// with the ceremony set): a ceremony method whose grant the identity lacks
// is refused at the gate, ahead of any authorizer, so an ABAC policy that
// would allow it explicitly cannot admit it. No permission at all refuses
// every method (fail closed).
func TestCeremonyGate_RequiresTheIntersectedGrant(t *testing.T) {
	readOnly := auth.WithIdentity(context.Background(),
		auth.NewTenantServiceCeremony("xkms", "acme", []string{string(permission.UsersRead)}))
	for _, method := range []string{"GetUser", "GetUserByEmail"} {
		if err := ceremonyGate(readOnly, method); err != nil {
			t.Errorf("ceremonyGate(%s) with users:read = %v; want admitted", method, err)
		}
	}
	none := auth.WithIdentity(context.Background(), auth.NewTenantServiceCeremony("xkms", "acme", nil))
	for _, ctx := range []context.Context{readOnly, none} {
		for method := range ceremonyOperations {
			if ctx == readOnly && ceremonyOperations[method] == permission.UsersRead {
				continue
			}
			var refused *auth.CeremonyOperationRefusedError
			if err := ceremonyGate(ctx, method); !errors.As(err, &refused) || refused.Method != method {
				t.Errorf("ceremonyGate(%s) without its grant = %v; want *CeremonyOperationRefusedError", method, err)
			}
		}
	}
}

// A nil context and a context without an identity are not a tenant service
// context: the gate and the admission leave the call to the transport's own
// rules, and neither panics.
func TestCeremonyGate_NilAndIdentitylessContext(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"nil":          nil,
		"identityless": context.Background(),
	} {
		t.Run(name, func(t *testing.T) {
			for _, method := range []string{"CeremonyStatus", "UpdateUser", "GetUser"} {
				if err := ceremonyGate(ctx, method); err != nil {
					t.Errorf("ceremonyGate(%s) = %v; want nil", method, err)
				}
				if err := ceremonyAdmit(ctx, method); err != nil {
					t.Errorf("ceremonyAdmit(%s) = %v; want nil", method, err)
				}
			}
		})
	}
}

// TestCeremonyTransportUser_ProjectsTheCeremonyView proves a ceremony
// identity reads ID, Email, Name, TenantID, Lifecycle and AuthMethods only.
func TestCeremonyTransportUser_ProjectsTheCeremonyView(t *testing.T) {
	u := &user.User{
		ID: 7, Username: "alice", Email: "alice@acme.test", Name: "Alice", TenantID: "acme",
		Lifecycle: user.LifecyclePending, AuthMethods: []string{"webauthn"}, RoleIDs: []string{"admin"},
		Attributes: map[string]string{"dept": "x"},
	}
	ceremony := auth.WithIdentity(context.Background(), auth.NewTenantServiceCeremony("xkms", "acme", []string{"users:read"}))
	got, err := ceremonyTransportUser(ceremony, nil, u)
	if err != nil {
		t.Fatalf("ceremonyTransportUser: %v", err)
	}
	if got.ID != 7 || got.Email != u.Email || got.Name != u.Name || got.TenantID != "acme" ||
		got.Lifecycle != string(user.LifecyclePending) || !reflect.DeepEqual(got.AuthMethods, u.AuthMethods) {
		t.Fatalf("ceremony view lost a field: %+v", got)
	}
	if got.Username != "" || got.RoleIDs != nil || got.Attributes != nil || got.CreatedAt != "" || got.CertBindings != nil {
		t.Fatalf("ceremony view carries more than the ceremony fields: %+v", got)
	}
}
