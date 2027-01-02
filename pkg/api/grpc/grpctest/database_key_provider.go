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

package grpctest

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// DatabaseKeyProvider holds the transport to the behaviour of a database
// whose key a key provider releases: a create that names a key reference, an
// unseal that takes no key, and a status that says how the provider answered.
func DatabaseKeyProvider(t *testing.T, start DatabaseStartFunc) {
	servicetest.RunKeyedDatabases(t, func(t *testing.T, svc service.DatabaseServicer) servicetest.KeyedTransport {
		tenants := authtest.NewTenants(t, tenantid.System)
		roles := authtest.BuiltInRoles(t, tenantid.System)
		admin := authtest.NewFixedAuthenticator(authtest.SystemDatabaseCallers()["admin"])
		mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(admin))
		client := pb.NewQRDBServiceClient(start(t, mw, tenants, svc))
		return servicetest.KeyedTransport{
			Create: func(ctx context.Context, cfg database.DatabaseConfig) error {
				_, err := client.DatabaseCreate(ctx, &pb.DatabaseCreateRequest{
					Name: cfg.Name, Backend: string(cfg.Backend), DataDir: cfg.DataDir,
					Barrier: &pb.DatabaseBarrierConfig{
						Enabled: cfg.Barrier.Enabled, Mode: cfg.Barrier.Mode, KeyRef: cfg.Barrier.KeyRef,
						SharesRequired: int32(cfg.Barrier.SharesRequired), SharesTotal: int32(cfg.Barrier.SharesTotal),
					},
				})
				return err
			},
			Update: func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error {
				_, err := client.DatabaseUpdateBarrier(ctx, &pb.DatabaseUpdateBarrierRequest{
					Name: name, Barrier: &pb.DatabaseBarrierConfig{Enabled: b.Enabled, Mode: b.Mode, KeyRef: b.KeyRef},
				})
				return err
			},
			Unseal: func(ctx context.Context, name, secret string) error {
				_, err := client.DatabaseUnseal(ctx, &pb.DatabaseUnsealRequest{Name: name, Secret: secret})
				return err
			},
			Status: func(ctx context.Context, name string) (servicetest.KeyedStatus, error) {
				st, err := client.DatabaseBarrierStatus(ctx, &pb.DatabaseBarrierStatusRequest{Name: name})
				if err != nil {
					return servicetest.KeyedStatus{}, err
				}
				kp := st.GetKeyProvider()
				out := servicetest.KeyedStatus{Sealed: st.GetSealed(), Outcome: kp.GetOutcome(), Custody: kp.GetCustody(), Raw: st.String()}
				if at := kp.GetAttemptedAt(); at != "" {
					out.AttemptedAt, err = time.Parse(time.RFC3339, at)
				}
				return out, err
			},
			Is: func(err error, code codes.Code) bool { return status.Code(err) == code },
		}
	})
}
