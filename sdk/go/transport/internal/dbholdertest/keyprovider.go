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

package dbholdertest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RunKeyProvider drives a database whose key a key provider releases through
// an SDK client: its create, its unseal and its status. start serves svc and
// returns the client under test. invalid is the status the transport carries
// for InvalidArgument, or 0 for the embedded transport, whose refusal is the
// service's own error. What the provider decided reaches every client as the
// typed outcome.
func RunKeyProvider(t *testing.T, invalid int, start func(t *testing.T, svc service.DatabaseServicer) transport.DatabaseClient) {
	servicetest.RunKeyedDatabases(t, func(t *testing.T, svc service.DatabaseServicer) servicetest.KeyedTransport {
		c := start(t, svc)
		return servicetest.KeyedTransport{
			Create: func(ctx context.Context, cfg database.DatabaseConfig) error {
				_, err := c.CreateDatabase(ctx, transport.CreateDatabaseRequest{
					Name: cfg.Name, Backend: string(cfg.Backend), DataDir: cfg.DataDir,
					Barrier: &transport.DatabaseBarrierConfig{
						Enabled: cfg.Barrier.Enabled, Mode: cfg.Barrier.Mode, KeyRef: cfg.Barrier.KeyRef,
						SharesRequired: cfg.Barrier.SharesRequired, SharesTotal: cfg.Barrier.SharesTotal,
					},
				})
				return err
			},
			Update: func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error {
				_, err := c.UpdateDatabaseBarrier(ctx, transport.UpdateDatabaseBarrierRequest{
					Name: name, Barrier: &transport.DatabaseBarrierConfig{Enabled: b.Enabled, Mode: b.Mode, KeyRef: b.KeyRef},
				})
				return err
			},
			Unseal: c.UnsealDatabase,
			Status: func(ctx context.Context, name string) (servicetest.KeyedStatus, error) {
				st, err := c.DatabaseBarrierStatus(ctx, name)
				if err != nil {
					return servicetest.KeyedStatus{}, err
				}
				raw, err := json.Marshal(st)
				out := servicetest.KeyedStatus{Sealed: st.Sealed, Raw: string(raw)}
				if kp := st.KeyProvider; kp != nil {
					out.Outcome, out.Custody, out.AttemptedAt = kp.Outcome, kp.Custody, kp.AttemptedAt
				}
				return out, err
			},
			Is: func(err error, code codes.Code) bool {
				switch code {
				case codes.PermissionDenied:
					return errors.Is(err, seal.ErrBarrierKeyRefused)
				case codes.Unavailable:
					return errors.Is(err, seal.ErrBarrierKeyUnavailable)
				}
				if invalid != 0 {
					return hasStatus(err, invalid)
				}
				_, supplied := errors.AsType[*database.ProviderBarrierKeyRefusedError](err)
				return supplied || errors.Is(err, seal.ErrKeyRefNotHonored)
			},
		}
	})
}
