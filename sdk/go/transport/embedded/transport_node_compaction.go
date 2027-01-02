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

	"github.com/jeremyhahn/go-qrdb/pkg/api/dbwire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// NodeCompaction returns the platform's node-keyspace compaction policy
// through the embedded admin service. The service refuses a context bound to
// any tenant but the system tenant.
func (t *Transport) NodeCompaction(ctx context.Context) (*transport.DatabaseCompactionConfig, error) {
	ctx, err := t.admit(ctx, "NodeCompaction")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "NodeCompaction"); err != nil {
		return nil, err
	}
	policy, err := t.adminSvc.NodeCompaction(ctx)
	if err != nil {
		return nil, translateError(err)
	}
	return dbwire.Compaction(policy), nil
}

// SetNodeCompaction sets the platform's node-keyspace compaction policy
// through the embedded admin service; nil turns it off. The service refuses
// a context bound to any tenant but the system tenant.
func (t *Transport) SetNodeCompaction(ctx context.Context, policy *transport.DatabaseCompactionConfig) (*transport.DatabaseCompactionConfig, error) {
	ctx, err := t.admit(ctx, "SetNodeCompaction")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "SetNodeCompaction"); err != nil {
		return nil, err
	}
	p := fromTransportCompactionConfig(policy)
	if err := t.adminSvc.SetNodeCompaction(ctx, p); err != nil {
		return nil, translateError(err)
	}
	return dbwire.Compaction(p.Normalized()), nil
}
