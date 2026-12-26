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

//go:build !integration

package main

import (
	"context"
	"errors"
	"slices"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newOwnPermsConnectionBinding returns a ConnectionBinding whose client's
// transport serves rc as its RBAC client; a nil rc gives a nil RBAC client,
// as a transport without one does.
func newOwnPermsConnectionBinding(t *testing.T, rc transport.RBACClient) *ConnectionBinding {
	t.Helper()
	mt, err := newMockAuthTransport()
	if err != nil {
		t.Fatalf("newMockAuthTransport: %v", err)
	}
	cl, err := sdk.NewClient(&rbacMockTransport{mockAuthTransport: mt, rbac: rc})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	if err := cl.Connect(context.Background()); err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	conn := NewConnectionBinding(testLogger(t))
	conn.SetClient(cl)
	return conn
}

func TestRoleBinding_ListOwnPermissions_Success(t *testing.T) {
	b := NewRoleBinding(testLogger(t), newOwnPermsConnectionBinding(t, &ownPermsRBAC{perms: ownPerms}))
	got, err := b.ListOwnPermissions()
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	if !slices.Equal(got, ownPerms) {
		t.Fatalf("ListOwnPermissions = %+v, want %+v", got, ownPerms)
	}
}

func TestRoleBinding_ListOwnPermissions_EmptyIsNotNil(t *testing.T) {
	b := NewRoleBinding(testLogger(t), newOwnPermsConnectionBinding(t, &ownPermsRBAC{}))
	got, err := b.ListOwnPermissions()
	if err != nil {
		t.Fatalf("ListOwnPermissions: %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("ListOwnPermissions = %#v, want an empty non-nil slice", got)
	}
}

func TestRoleBinding_ListOwnPermissions_NoRBACClient(t *testing.T) {
	b := NewRoleBinding(testLogger(t), newOwnPermsConnectionBinding(t, nil))
	_, err := b.ListOwnPermissions()
	var unavailable *RBACClientUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("ListOwnPermissions err = %v, want *RBACClientUnavailableError", err)
	}
}

func TestRoleBinding_ListOwnPermissions_ServerError(t *testing.T) {
	want := errors.New("unauthenticated")
	b := NewRoleBinding(testLogger(t), newOwnPermsConnectionBinding(t, &ownPermsRBAC{err: want}))
	if _, err := b.ListOwnPermissions(); !errors.Is(err, want) {
		t.Fatalf("ListOwnPermissions err = %v, want %v", err, want)
	}
}

func TestRoleBinding_ListOwnPermissions_NotConnected(t *testing.T) {
	b := NewRoleBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	if _, err := b.ListOwnPermissions(); err == nil {
		t.Fatal("ListOwnPermissions on a disconnected binding returned no error")
	}
}
