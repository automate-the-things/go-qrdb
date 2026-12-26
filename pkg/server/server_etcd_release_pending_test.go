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

//go:build qrdb_etcd

package server

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// TestEtcdRequestAuthorizer_ClosedWhileReleasePending: the etcd authorizer
// composed as the server builds it (nodeRefusal = Server.nodeRefusal) on a
// node with no cluster seal refuses requests and stream opens while the
// node's probe reports (sealed, unconfirmed) -- an embedded node its restart
// release check has not admitted -- before it authenticates anyone, and
// stops refusing once the probe opens.
func TestEtcdRequestAuthorizer_ClosedWhileReleasePending(t *testing.T) {
	probe := &stateProbe{sealed: true, unconfirmed: true}
	s := &Server{opts: serverOptions{sealedWindowProbe: probe}}
	a := &etcdRequestAuthorizer{nodeRefusal: s.nodeRefusal}

	err := a.openRefusal()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("pending node: stream open = %v, want codes.Unavailable", err)
	}
	// AuthorizeRequest refuses before it reaches the (absent) auth middleware.
	if _, err := a.AuthorizeRequest(context.Background(), permission.Permission("kv:get")); status.Code(err) != codes.Unavailable {
		t.Fatalf("pending node: request = %v, want codes.Unavailable", err)
	}

	probe.sealed, probe.unconfirmed = false, false
	if err := a.openRefusal(); err != nil {
		t.Fatalf("admitted node: stream open = %v, want nil", err)
	}
}
