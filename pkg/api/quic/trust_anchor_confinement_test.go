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
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
)

// TestQUICTrustAnchors_AnotherTenantIsRefusedWithOrWithoutTheHandlerGate:
// add, list and remove on another tenant's anchors are refused by the
// handler's tenancy gate and, with no middleware at all, by the service.
func TestQUICTrustAnchors_AnotherTenantIsRefusedWithOrWithoutTheHandlerGate(t *testing.T) {
	for _, withMW := range []bool{true, false} {
		anchors := trustanchor.NewKVRegistry(kvstore.NewMemoryKVStore())
		opts := []ServerOption{WithCertEnrollment(service.NewCertEnrollmentService(nil, nil, anchors))}
		if withMW {
			roles := &mockRoleService{resolvePermissionsFn: func(context.Context, []string) ([]permission.Permission, error) {
				return []permission.Permission{permission.TrustAnchorsAdd, permission.TrustAnchorsList, permission.TrustAnchorsRemove}, nil
			}}
			opts = append(opts, WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))))
		}
		srv := NewServer(nil, nil, "localhost:0", opts...)

		globexPEM, err := certtest.NewCAPEM("globex-root")
		if err != nil {
			t.Fatal(err)
		}
		seeded, err := anchors.Add(context.Background(), "globex", globexPEM)
		if err != nil {
			t.Fatalf("seed: %v", err)
		}
		rogue, err := certtest.NewCAPEM("rogue")
		if err != nil {
			t.Fatal(err)
		}
		ctx := tenant.WithTenantID(auth.WithIdentity(context.Background(), &auth.Identity{Subject: "acme-admin", TenantID: "acme", Roles: []string{"admin"}}), "acme")

		calls := map[string]func() error{
			"add": func() error {
				p, _ := proto.Marshal(&pb.TrustAnchorAddRequest{TenantId: "globex", CertsPem: string(rogue)})
				_, err := srv.handleTrustAnchorAdd(ctx, p)
				return err
			},
			"list": func() error {
				p, _ := proto.Marshal(&pb.TrustAnchorListRequest{TenantId: "globex"})
				_, err := srv.handleTrustAnchorList(ctx, p)
				return err
			},
			"remove": func() error {
				p, _ := proto.Marshal(&pb.TrustAnchorRemoveRequest{TenantId: "globex", Fingerprint: seeded[0].Fingerprint})
				_, err := srv.handleTrustAnchorRemove(ctx, p)
				return err
			},
		}
		for name, call := range calls {
			err := call()
			if err == nil {
				t.Fatalf("middleware=%v %s: tenant acme acted on tenant globex's anchors", withMW, name)
			}
			var denied *tenant.CrossTenantDeniedError
			if !withMW && !errors.As(err, &denied) {
				t.Fatalf("middleware=false %s: err = %v, want the service's *tenant.CrossTenantDeniedError", name, err)
			}
			if withMW && !errors.Is(err, auth.ErrUnauthorized) {
				t.Fatalf("middleware=true %s: err = %v, want the gate's authorization refusal", name, err)
			}
		}
		left, err := anchors.List(context.Background(), "globex")
		if err != nil || len(left) != 1 || left[0].Fingerprint != seeded[0].Fingerprint {
			t.Fatalf("middleware=%v: globex's anchors = %v, %v; want only the seeded one", withMW, left, err)
		}
	}
}
