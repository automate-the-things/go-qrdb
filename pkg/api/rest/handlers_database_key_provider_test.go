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

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// restRefusalError is a REST answer that is not a success.
type restRefusalError struct {
	status int
	body   string
}

func (a *restRefusalError) Error() string { return fmt.Sprintf("%d: %s", a.status, a.body) }

// TestDatabaseKeyProvider_REST runs the key-provider suite over the
// /v1/databases routes.
func TestDatabaseKeyProvider_REST(t *testing.T) {
	statuses := map[codes.Code]int{
		codes.InvalidArgument:  http.StatusBadRequest,
		codes.PermissionDenied: http.StatusForbidden,
		codes.Unavailable:      http.StatusServiceUnavailable,
	}
	servicetest.RunKeyedDatabases(t, func(t *testing.T, svc service.DatabaseServicer) servicetest.KeyedTransport {
		srv := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithDatabaseService(svc))
		call := func(ctx context.Context, method, path string, in any) (string, error) {
			var body bytes.Buffer
			if in != nil {
				if err := json.NewEncoder(&body).Encode(in); err != nil {
					return "", err
				}
			}
			rec := httptest.NewRecorder()
			srv.dispatch(rec, httptest.NewRequestWithContext(ctx, method, path, &body))
			if rec.Code >= http.StatusBadRequest {
				return "", &restRefusalError{status: rec.Code, body: rec.Body.String()}
			}
			return rec.Body.String(), nil
		}
		return servicetest.KeyedTransport{
			Create: func(ctx context.Context, cfg database.DatabaseConfig) error {
				_, err := call(ctx, http.MethodPost, "/v1/databases", map[string]any{
					"name": cfg.Name, "backend": cfg.Backend, "dataDir": cfg.DataDir,
					"barrier": map[string]any{
						"enabled": cfg.Barrier.Enabled, "mode": cfg.Barrier.Mode, "keyRef": cfg.Barrier.KeyRef,
						"sharesRequired": cfg.Barrier.SharesRequired, "sharesTotal": cfg.Barrier.SharesTotal,
					},
				})
				return err
			},
			Update: func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error {
				_, err := call(ctx, http.MethodPatch, "/v1/databases/"+name+"/barrier", map[string]any{
					"enabled": b.Enabled, "mode": b.Mode, "keyRef": b.KeyRef,
				})
				return err
			},
			Unseal: func(ctx context.Context, name, secret string) error {
				var in any
				if secret != "" {
					in = map[string]string{"secret": secret}
				}
				_, err := call(ctx, http.MethodPost, "/v1/databases/"+name+"/unseal", in)
				return err
			},
			Status: func(ctx context.Context, name string) (servicetest.KeyedStatus, error) {
				raw, err := call(ctx, http.MethodGet, "/v1/databases/"+name+"/barrier/status", nil)
				if err != nil {
					return servicetest.KeyedStatus{}, err
				}
				var body struct {
					Sealed      bool                            `json:"sealed"`
					KeyProvider tenant.BarrierKeyProviderStatus `json:"key_provider"`
				}
				err = json.Unmarshal([]byte(raw), &body)
				kp := body.KeyProvider
				return servicetest.KeyedStatus{Sealed: body.Sealed, Outcome: kp.Outcome, Custody: kp.Custody, AttemptedAt: kp.AttemptedAt, Raw: raw}, err
			},
			Is: func(err error, code codes.Code) bool {
				a, ok := err.(*restRefusalError)
				return ok && a.status == statuses[code]
			},
		}
	})
}
