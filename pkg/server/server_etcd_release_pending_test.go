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
