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
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// SealDatabase seals a database's barrier via the qrdb_database_seal tool.
func (t *Transport) SealDatabase(ctx context.Context, name string) error {
	if _, err := t.callTool(ctx, "qrdb_database_seal", map[string]any{"name": name}); err != nil {
		return &transport.RequestError{Method: "SealDatabase", Err: err}
	}
	return nil
}

// UnsealDatabase unseals a database's barrier via the qrdb_database_unseal tool.
func (t *Transport) UnsealDatabase(ctx context.Context, name, secret string) error {
	ctx, err := t.guardSecret(ctx, transport.DatabaseUnsealSecret(secret))
	if err != nil {
		return err
	}
	args := map[string]any{"name": name}
	putStringSecret(args, "secret", secret)
	if _, err := t.callTool(ctx, "qrdb_database_unseal", args); err != nil {
		return &transport.RequestError{Method: "UnsealDatabase", Err: err}
	}
	return nil
}

// DatabaseBarrierStatus returns a database barrier's status via the
// qrdb_database_barrier_status tool. The tool marshals the service-layer
// seal.BarrierStatus directly (PascalCase, no json tags).
func (t *Transport) DatabaseBarrierStatus(ctx context.Context, name string) (*transport.DatabaseBarrierStatus, error) {
	text, err := t.callTool(ctx, "qrdb_database_barrier_status", map[string]any{"name": name})
	if err != nil {
		return nil, &transport.RequestError{Method: "DatabaseBarrierStatus", Err: err}
	}
	var wire struct {
		Sealed         bool
		Strategy       string
		HardwareBacked bool
		InitializedAt  time.Time
		ClusterSeal    *transport.ClusterSeal              `json:"cluster_seal"`
		KeyProvider    *transport.TenantBarrierKeyProvider `json:"key_provider"`
	}
	if jsonErr := json.Unmarshal([]byte(text), &wire); jsonErr != nil {
		return nil, &transport.RequestError{Method: "DatabaseBarrierStatus", Err: &jsonDecodeError{Err: jsonErr}}
	}
	return &transport.DatabaseBarrierStatus{
		Sealed:         wire.Sealed,
		Strategy:       wire.Strategy,
		HardwareBacked: wire.HardwareBacked,
		InitializedAt:  wire.InitializedAt,
		ClusterSeal:    wire.ClusterSeal,
		KeyProvider:    wire.KeyProvider,
	}, nil
}
