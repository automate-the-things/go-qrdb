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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// A holder of users:create reads the capability report without
// admin:capabilities (permission.AlsoGrantedBy): the Go SDK reads it to
// confirm pending-user-ttl before it sends a TTL (clause (5), review finding
// #2465), so a provisioner's TTL create keeps working once the SDK refuses an
// unconfirmed TTL.
func TestAuthorize_UsersCreateAlsoGrantsCapabilities(t *testing.T) {
	m, _ := newEvalMiddleware(map[string]map[string]bool{
		"prov@t1":   {string(permission.UsersCreate): true},
		"admin@t1":  {string(permission.AdminCapabilities): true},
		"reader@t1": {string(permission.UsersRead): true},
	})
	for subject, want := range map[string]bool{"prov": true, "admin": true, "reader": false} {
		ctx := callerCtx(&auth.Identity{Subject: subject, TenantID: "t1"})
		err := m.AuthorizeTenant(ctx, "t1", permission.AdminCapabilities)
		if want && err != nil {
			t.Fatalf("%s: admin:capabilities refused: %v", subject, err)
		}
		if !want && !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("%s: admin:capabilities = %v; want ErrUnauthorized", subject, err)
		}
	}
}

// The alternate grant is one-way and confined to the permission it is
// declared for: admin:capabilities does not grant users:create, and
// users:create grants no other admin permission.
func TestAuthorize_AlsoGrantedIsOneWay(t *testing.T) {
	m, _ := newEvalMiddleware(map[string]map[string]bool{
		"prov@t1":  {string(permission.UsersCreate): true},
		"admin@t1": {string(permission.AdminCapabilities): true},
	})
	prov := callerCtx(&auth.Identity{Subject: "prov", TenantID: "t1"})
	for _, perm := range []permission.Permission{permission.AdminStatus, permission.AdminDrain, permission.UsersDelete} {
		if err := m.AuthorizeTenant(prov, "t1", perm); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("users:create holder, %s = %v; want ErrUnauthorized", perm, err)
		}
	}
	admin := callerCtx(&auth.Identity{Subject: "admin", TenantID: "t1"})
	if err := m.AuthorizeTenant(admin, "t1", permission.UsersCreate); !errors.Is(err, auth.ErrUnauthorized) {
		t.Fatalf("admin:capabilities holder, users:create = %v; want ErrUnauthorized", err)
	}
}

// failingAuthorizer answers every decision with err and counts them.
type failingAuthorizer struct {
	err   error
	calls int
}

func (f *failingAuthorizer) Authorize(context.Context, *auth.Identity, string, string) error {
	f.calls++
	return f.err
}

// Only a refusal on permissions tries the alternate grant: a store or
// resolution failure stays the answer, with one decision made.
func TestAuthorize_AlsoGrantedNotTriedOnFailure(t *testing.T) {
	cause := errors.New("role store unavailable")
	f := &failingAuthorizer{err: cause}
	m := New(f)
	ctx := callerCtx(&auth.Identity{Subject: "prov", TenantID: "t1"})
	if err := m.AuthorizeTenant(ctx, "t1", permission.AdminCapabilities); !errors.Is(err, cause) {
		t.Fatalf("err = %v; want the store failure", err)
	}
	if f.calls != 1 {
		t.Fatalf("%d decision(s); want 1: a failure is not retried as another permission", f.calls)
	}
}
