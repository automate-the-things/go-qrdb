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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A tenant that seals after the caller was authorized is refused where its
// service is resolved. Every resolver tells the reason to the caller whose
// certificate names that tenant, and to no other caller.
func TestResolvers_TenantSealedReason(t *testing.T) {
	reg := &recordingRegistry{err: tenantseal.Sealed("vault", &service.BarrierSealedError{TenantID: "vault"})}
	scoped := withRegistry(tenant.WithTenantID(context.Background(), "vault"), reg)
	resolvers := map[string]func(context.Context) error{
		"kv": func(ctx context.Context) error {
			_, err := resolveKV(ctx, nil)
			return err
		},
		"mvcc": func(ctx context.Context) error {
			_, err := resolveMVCC(ctx, nil)
			return err
		},
		"tx": func(ctx context.Context) error {
			_, err := resolveTx(ctx, nil)
			return err
		},
		"batch": func(ctx context.Context) error {
			_, err := resolveBatch(ctx, nil)
			return err
		},
		"watch": func(ctx context.Context) error {
			_, err := resolveWatch(ctx, nil)
			return err
		},
		"lease": func(ctx context.Context) error {
			_, err := resolveLease(ctx, nil)
			return err
		},
		"index": func(ctx context.Context) error {
			_, err := resolveIndex(ctx, nil)
			return err
		},
		"ts": func(ctx context.Context) error {
			_, err := resolveTS(ctx, nil)
			return err
		},
		"vector": func(ctx context.Context) error {
			_, err := resolveVector(ctx, nil)
			return err
		},
		"lock": func(ctx context.Context) error {
			_, err := resolveLock(ctx, nil)
			return err
		},
		"collection": func(ctx context.Context) error {
			_, err := resolveCollection(ctx, nil, "db")
			return err
		},
	}
	callers := []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"certificate of the tenant", tenantseal.WithCertificateTenant(scoped, "vault"), replicaforward.ReasonTenantSealed},
		{"certificate of another tenant", tenantseal.WithCertificateTenant(scoped, "acme"), ""},
		{"no certificate", scoped, ""},
	}
	for name, resolve := range resolvers {
		for _, caller := range callers {
			t.Run(name+"/"+caller.name, func(t *testing.T) {
				err := resolve(caller.ctx)
				var sealed *service.BarrierSealedError
				if !errors.As(err, &sealed) {
					t.Fatalf("resolve = %v, want *service.BarrierSealedError", err)
				}
				if reason, _, _ := errclass.Refusal(err); reason != caller.want {
					t.Fatalf("reason = %q, want %q", reason, caller.want)
				}
			})
		}
	}
}
