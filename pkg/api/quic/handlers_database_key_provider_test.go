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
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
)

// TestDatabaseKeyProvider_QUIC runs the key-provider suite over the QUIC
// database handlers.
func TestDatabaseKeyProvider_QUIC(t *testing.T) {
	servicetest.RunKeyedDatabases(t, func(t *testing.T, svc service.DatabaseServicer) servicetest.KeyedTransport {
		s := NewServer(nil, nil, "127.0.0.1:0", WithDatabaseService(svc))
		return servicetest.KeyedTransport{
			Create: func(ctx context.Context, cfg database.DatabaseConfig) error {
				payload, err := json.Marshal(map[string]any{
					"name": cfg.Name, "backend": cfg.Backend, "dataDir": cfg.DataDir,
					"barrier": map[string]any{
						"enabled": cfg.Barrier.Enabled, "mode": cfg.Barrier.Mode, "keyRef": cfg.Barrier.KeyRef,
						"sharesRequired": cfg.Barrier.SharesRequired, "sharesTotal": cfg.Barrier.SharesTotal,
					},
				})
				if err != nil {
					return err
				}
				_, err = s.handleDatabaseCreate(ctx, payload)
				return err
			},
			Update: func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error {
				payload, err := json.Marshal(map[string]any{
					"name": name, "barrier": map[string]any{"enabled": b.Enabled, "mode": b.Mode, "keyRef": b.KeyRef},
				})
				if err != nil {
					return err
				}
				_, err = s.handleDatabaseUpdateBarrier(ctx, payload)
				return err
			},
			Unseal: func(ctx context.Context, name, secret string) error {
				return dbHolderCall(t, ctx, s.handleDatabaseUnseal, &pb.DatabaseUnsealRequest{Name: name, Secret: secret}, &emptypb.Empty{})
			},
			Status: func(ctx context.Context, name string) (servicetest.KeyedStatus, error) {
				var st pb.DatabaseBarrierStatusResponse
				if err := dbHolderCall(t, ctx, s.handleDatabaseBarrierStatus, &pb.DatabaseBarrierStatusRequest{Name: name}, &st); err != nil {
					return servicetest.KeyedStatus{}, err
				}
				kp := st.GetKeyProvider()
				out := servicetest.KeyedStatus{Sealed: st.GetSealed(), Outcome: kp.GetOutcome(), Custody: kp.GetCustody(), Raw: st.String()}
				var err error
				if at := kp.GetAttemptedAt(); at != "" {
					out.AttemptedAt, err = time.Parse(time.RFC3339, at)
				}
				return out, err
			},
			Is: func(err error, code codes.Code) bool {
				want, ok := wire.StatusForGRPCCode(code)
				return ok && ServiceErrorStatus(err) == want
			},
		}
	})
}
