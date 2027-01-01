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

package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// server.New gives the admin service the node's audit logger under its
// configured failure policy, so a node is recorded as the system tenant's
// under the posture the operator chose.
func TestNew_WiresTheSystemNodeControls(t *testing.T) {
	for policy, refused := range map[string]bool{"fail-closed": true, "fail-open": false, "no-such-policy": true} {
		t.Run(policy, func(t *testing.T) {
			cfg := testConfig(t, false, false)
			cfg.Auth.AuditFailurePolicy = policy
			admin := service.NewAdminService(nil, service.WithClusterJoinTokenStore(kvstore.NewMemoryKVStore(), "example.org"))
			New(cfg, newMockKVService(), admin, WithAuditLogger(downAuditLogger{}))

			_, _, err := admin.(service.ClusterJoinTokenMinter).MintJoinToken(context.Background(), "node-2", 0, true)
			var gate *audit.GateError
			if got := errors.As(err, &gate); got != refused || !refused && err != nil {
				t.Fatalf("mint with a down sink = %v; refused %t, want %t", err, got, refused)
			}
		})
	}
}
