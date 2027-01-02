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
	"context"
	"net/url"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// restDatabaseBarrierStatus is the on-wire JSON shape returned by the database
// barrier-status endpoint (initialized_at is an RFC3339 string).
type restDatabaseBarrierStatus struct {
	Sealed         bool                                `json:"sealed"`
	Strategy       string                              `json:"strategy"`
	HardwareBacked bool                                `json:"hardware_backed"`
	InitializedAt  string                              `json:"initialized_at"`
	ClusterSeal    *transport.ClusterSeal              `json:"cluster_seal,omitempty"`
	KeyProvider    *transport.TenantBarrierKeyProvider `json:"key_provider,omitempty"`
}

// SealDatabase seals a database's barrier. Maps to POST /v1/databases/{name}/seal.
func (t *Transport) SealDatabase(ctx context.Context, name string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	path := "/v1/databases/" + url.PathEscape(name) + "/seal"
	return t.postJSONNoContent(ctx, "SealDatabase", path, struct{}{})
}

// UnsealDatabase unseals a database's barrier. Maps to POST /v1/databases/{name}/unseal.
func (t *Transport) UnsealDatabase(ctx context.Context, name, secret string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	ctx, err := t.guardSecret(ctx, transport.DatabaseUnsealSecret(secret))
	if err != nil {
		return err
	}
	path := "/v1/databases/" + url.PathEscape(name) + "/unseal"
	return t.postJSONNoContent(ctx, "UnsealDatabase", path, map[string]string{"secret": secret})
}

// DatabaseBarrierStatus returns a database barrier's status. Maps to
// GET /v1/databases/{name}/barrier/status.
func (t *Transport) DatabaseBarrierStatus(ctx context.Context, name string) (*transport.DatabaseBarrierStatus, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	path := "/v1/databases/" + url.PathEscape(name) + "/barrier/status"
	var wire restDatabaseBarrierStatus
	if err := t.getJSONDecode(ctx, "DatabaseBarrierStatus", path, &wire); err != nil {
		return nil, err
	}
	out := &transport.DatabaseBarrierStatus{
		Sealed:         wire.Sealed,
		Strategy:       wire.Strategy,
		HardwareBacked: wire.HardwareBacked,
		ClusterSeal:    wire.ClusterSeal,
		KeyProvider:    wire.KeyProvider,
	}
	if wire.InitializedAt != "" {
		if ts, err := time.Parse(time.RFC3339, wire.InitializedAt); err == nil {
			out.InitializedAt = ts
		}
	}
	return out, nil
}
