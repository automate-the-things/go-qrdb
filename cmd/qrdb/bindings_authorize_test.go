//go:build !integration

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

//go:build !integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// authorizeRBAC is an RBACClient whose Authorize records the question and
// returns err.
type authorizeRBAC struct {
	err      error
	identity *transport.Identity
	resource string
	action   string
	calls    int
}

func (r *authorizeRBAC) Authorize(_ context.Context, identity *transport.Identity, resource, action string) error {
	r.calls++
	r.identity = identity
	r.resource = resource
	r.action = action
	return r.err
}

func (r *authorizeRBAC) ListPermissions(context.Context, *transport.Identity) ([]transport.PermissionInfo, error) {
	return nil, auth.ErrUnauthorized
}

func (r *authorizeRBAC) ListOwnPermissions(context.Context) ([]transport.PermissionInfo, error) {
	return nil, auth.ErrUnauthorized
}

// newAuthorizeRoleBinding returns a RoleBinding connected to a client whose
// transport's RBAC client is rc (nil = the transport has none).
func newAuthorizeRoleBinding(t *testing.T, rc transport.RBACClient) *RoleBinding {
	t.Helper()
	mt, err := newMockAuthTransport()
	if err != nil {
		t.Fatalf("newMockAuthTransport: %v", err)
	}
	cl, err := sdk.NewClient(&rbacMockTransport{mockAuthTransport: mt, rbac: rc})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	conn := NewConnectionBinding(testLogger(t))
	conn.client.Store(cl)
	return NewRoleBinding(testLogger(t), conn)
}

var authorizeBob = &AuthorizeInput{
	Identity: &AuthorizeIdentity{Subject: "bob", TenantID: "acme", Roles: []string{"reader"}},
	Resource: "kv",
	Action:   "put",
}

func TestRoleBinding_Authorize_Allowed(t *testing.T) {
	rc := &authorizeRBAC{}
	b := newAuthorizeRoleBinding(t, rc)
	got, err := b.Authorize(authorizeBob)
	if err != nil {
		t.Fatalf("Authorize = %v, want nil", err)
	}
	if !got.Allowed || got.Reason != "" {
		t.Fatalf("decision = %+v, want allowed with no reason", got)
	}
	want := &transport.Identity{Subject: "bob", TenantID: "acme", Roles: []string{"reader"}}
	if rc.calls != 1 || !reflect.DeepEqual(rc.identity, want) || rc.resource != "kv" || rc.action != "put" {
		t.Fatalf("asked %d time(s) identity=%+v resource=%q action=%q", rc.calls, rc.identity, rc.resource, rc.action)
	}
}

func TestRoleBinding_Authorize_RemoteDenial(t *testing.T) {
	rc := &authorizeRBAC{err: &transport.AuthorizationDeniedError{Resource: "kv", Action: "put", Reason: "x"}}
	got, err := newAuthorizeRoleBinding(t, rc).Authorize(authorizeBob)
	if err != nil {
		t.Fatalf("Authorize = %v, want a decision", err)
	}
	if got.Allowed || got.Reason != "x" {
		t.Fatalf("decision = %+v, want denied with reason x", got)
	}
}

func TestRoleBinding_Authorize_EmbeddedDenial(t *testing.T) {
	rc := &authorizeRBAC{err: fmt.Errorf("no grant for kv:put: %w", auth.ErrUnauthorized)}
	got, err := newAuthorizeRoleBinding(t, rc).Authorize(authorizeBob)
	if err != nil {
		t.Fatalf("Authorize = %v, want a decision", err)
	}
	if got.Allowed || got.Reason == "" {
		t.Fatalf("decision = %+v, want denied with a reason", got)
	}
}

func TestRoleBinding_Authorize_RefusedQuestionIsAnError(t *testing.T) {
	refused := errors.New("permissions:resolve required")
	rc := &authorizeRBAC{err: refused}
	got, err := newAuthorizeRoleBinding(t, rc).Authorize(authorizeBob)
	if !errors.Is(err, refused) {
		t.Fatalf("Authorize = %+v, %v; want the refusal as an error", got, err)
	}
	if got != nil {
		t.Fatalf("decision = %+v, want nil on a refused question", got)
	}
}

func TestRoleBinding_Authorize_NoIdentityAsksAboutTheCaller(t *testing.T) {
	rc := &authorizeRBAC{err: &transport.InvalidIdentityError{}}
	_, err := newAuthorizeRoleBinding(t, rc).Authorize(&AuthorizeInput{Resource: "kv", Action: "get"})
	if err == nil {
		t.Fatal("Authorize without an identity returned no error")
	}
	if rc.calls != 1 || rc.identity != nil {
		t.Fatalf("asked %d time(s) with identity %+v, want once with nil", rc.calls, rc.identity)
	}
}

func TestRoleBinding_Authorize_NoRBACClient(t *testing.T) {
	_, err := newAuthorizeRoleBinding(t, nil).Authorize(authorizeBob)
	var unavailable *RBACClientUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("Authorize = %v, want *RBACClientUnavailableError", err)
	}
}

func TestRoleBinding_Authorize_NotConnected(t *testing.T) {
	b := NewRoleBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	_, err := b.Authorize(authorizeBob)
	var notConn *NotConnectedError
	if !errors.As(err, &notConn) {
		t.Fatalf("Authorize = %v, want *NotConnectedError", err)
	}
}

// TestRoleBinding_Authorize_WireShape pins the JSON the TypeScript SDK sends
// to RoleBinding.Authorize and the decision it reads back.
func TestRoleBinding_Authorize_WireShape(t *testing.T) {
	var in AuthorizeInput
	body := `{"identity":{"subject":"bob","tenant_id":"acme","roles":["reader"]},"resource":"kv","action":"put"}`
	if err := json.Unmarshal([]byte(body), &in); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if !reflect.DeepEqual(&in, authorizeBob) {
		t.Fatalf("decoded %+v, want %+v", in, authorizeBob)
	}
	out, err := json.Marshal(&transport.AuthorizeDecision{Allowed: false, Reason: "x"})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if string(out) != `{"allowed":false,"reason":"x"}` {
		t.Fatalf("decision JSON = %s", out)
	}
}
