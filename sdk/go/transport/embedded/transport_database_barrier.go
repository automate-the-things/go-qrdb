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

package embedded

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sealconv"
)

// SealDatabase seals a database's encryption barrier via the injected service.
func (t *Transport) SealDatabase(ctx context.Context, name string) error {
	ctx, err := t.admit(ctx, "SealDatabase")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "SealDatabase"); err != nil {
		return err
	}
	if t.dbSvc == nil {
		return &NilServiceError{Service: "DatabaseServicer"}
	}
	return t.dbSvc.SealDatabase(ctx, name)
}

// UnsealDatabase unseals a database's encryption barrier via the injected service.
func (t *Transport) UnsealDatabase(ctx context.Context, name, secret string) error {
	ctx, err := t.admit(ctx, "UnsealDatabase")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "UnsealDatabase"); err != nil {
		return err
	}
	if t.dbSvc == nil {
		return &NilServiceError{Service: "DatabaseServicer"}
	}
	creds, err := seal.CredentialsFor(ctx, []byte(secret))
	if err != nil {
		return delayed("UnsealDatabase", err)
	}
	defer seal.DestroyCredentials(creds)
	return t.dbSvc.UnsealDatabase(ctx, name, creds)
}

// DatabaseBarrierStatus returns a database barrier's status via the injected service.
func (t *Transport) DatabaseBarrierStatus(ctx context.Context, name string) (*transport.DatabaseBarrierStatus, error) {
	ctx, err := t.admit(ctx, "DatabaseBarrierStatus")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "DatabaseBarrierStatus"); err != nil {
		return nil, err
	}
	if t.dbSvc == nil {
		return nil, &NilServiceError{Service: "DatabaseServicer"}
	}
	st, err := t.dbSvc.DatabaseBarrierStatus(ctx, name)
	if err != nil {
		return nil, delayed("DatabaseBarrierStatus", err)
	}
	return &transport.DatabaseBarrierStatus{
		Sealed:         st.Sealed,
		Strategy:       string(st.Strategy),
		HardwareBacked: st.HardwareBacked,
		InitializedAt:  st.InitializedAt,
		ClusterSeal:    sealconv.FromReport(st.ClusterSeal),
		KeyProvider:    barrierKeyProviderFromTenant(st.KeyProvider),
	}, nil
}
