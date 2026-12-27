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

package mcp

import (
	"context"
	"encoding/json"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestDatabaseKeyProvider_MCP runs the key-provider suite over the
// qrdb_database_* tools.
func TestDatabaseKeyProvider_MCP(t *testing.T) {
	servicetest.RunKeyedDatabases(t, func(t *testing.T, svc service.DatabaseServicer) servicetest.KeyedTransport {
		return servicetest.KeyedTransport{
			Create: func(ctx context.Context, cfg database.DatabaseConfig) error {
				_, err := handleDatabaseCreate(svc)(ctx, buildCallToolRequest(t, "qrdb_database_create", map[string]any{
					"name": cfg.Name, "backend": string(cfg.Backend), "data_dir": cfg.DataDir,
					"barrier_enabled": cfg.Barrier.Enabled, "barrier_mode": cfg.Barrier.Mode, "barrier_key_ref": cfg.Barrier.KeyRef,
					"barrier_shares_required": cfg.Barrier.SharesRequired, "barrier_shares_total": cfg.Barrier.SharesTotal,
				}))
				return err
			},
			Update: func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error {
				_, err := handleDatabaseUpdateBarrier(svc)(ctx, buildCallToolRequest(t, "qrdb_database_update_barrier", map[string]any{
					"name": name, "enabled": b.Enabled, "mode": b.Mode, "key_ref": b.KeyRef,
				}))
				return err
			},
			Unseal: func(ctx context.Context, name, secret string) error {
				args := map[string]any{"name": name}
				if secret != "" {
					args["secret"] = secret
				}
				_, err := handleDatabaseUnseal(svc)(ctx, buildCallToolRequest(t, "qrdb_database_unseal", args))
				return err
			},
			Status: func(ctx context.Context, name string) (servicetest.KeyedStatus, error) {
				res, err := handleDatabaseBarrierStatus(svc)(ctx, buildCallToolRequest(t, "qrdb_database_barrier_status", map[string]any{"name": name}))
				if err != nil {
					return servicetest.KeyedStatus{}, err
				}
				out := servicetest.KeyedStatus{Raw: resultText(t, res)}
				var body struct {
					Sealed      bool                            `json:"sealed"`
					KeyProvider tenant.BarrierKeyProviderStatus `json:"key_provider"`
				}
				err = json.Unmarshal([]byte(out.Raw), &body)
				out.Sealed = body.Sealed
				out.Outcome, out.Custody, out.AttemptedAt = body.KeyProvider.Outcome, body.KeyProvider.Custody, body.KeyProvider.AttemptedAt
				return out, err
			},
			Is: func(err error, code codes.Code) bool {
				return err != nil && ServiceErrorCode(err) == codeByGRPCCode[code]
			},
		}
	})
}
