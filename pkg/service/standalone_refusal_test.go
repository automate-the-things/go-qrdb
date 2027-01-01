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

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// standaloneAdmin is the admin service of a standalone node. The refusals
// under test never reach the host's engine.
func standaloneAdmin(t *testing.T, opts ...AdminServiceOption) *AdminService {
	t.Helper()
	svc, ok := NewAdminService(&backend.LocalBackend{}, opts...).(*AdminService)
	if !ok {
		t.Fatal("NewAdminService did not return an *AdminService")
	}
	return svc
}

// TestStandaloneRefusal_NamesTheVerb: every verb the services refuse on a
// standalone host names itself in the typed refusal.
func TestStandaloneRefusal_NamesTheVerb(t *testing.T) {
	ctx := context.Background()
	admin := standaloneAdmin(t)
	rebalance := NewRebalanceService(&backend.LocalBackend{})

	for op, call := range map[string]func() error{
		"Peers":     func() error { _, err := admin.Peers(ctx); return err },
		"Drain":     func() error { return admin.Drain(ctx) },
		"StopShard": func() error { return admin.StopShard(ctx, 1) },
		"StartShard": func() error {
			return admin.StartShard(ctx, &StartShardRequest{ShardID: 7, ReplicaID: 1})
		},
		"GetShardState":           func() error { _, err := admin.GetShardState(ctx, 1); return err },
		"GetTopology":             func() error { _, err := admin.GetTopology(ctx); return err },
		"StateHashes":             func() error { _, err := admin.StateHashes(ctx, nil); return err },
		"WithdrawFeature":         func() error { _, err := admin.WithdrawFeature(ctx, "x"); return err },
		"ListPendingJoinRequests": func() error { _, err := admin.ListPendingJoinRequests(ctx); return err },
		"ApproveJoinRequest":      func() error { return admin.ApproveJoinRequest(ctx, "r", "n", false) },
		"RejectJoinRequest":       func() error { return admin.RejectJoinRequest(ctx, "r", "no") },
		"MintJoinToken":           func() error { _, _, err := admin.MintJoinToken(ctx, "n", 0, false); return err },
		"RetireJoinIdentity":      func() error { return admin.RetireJoinIdentity(ctx, "n", "gone") },
		"GetShardStats":           func() error { _, err := rebalance.GetShardStats(ctx, 1); return err },
		"CreateRebalancePlan":     func() error { _, err := rebalance.CreateRebalancePlan(ctx, nil); return err },
		"ExecuteRebalance":        func() error { _, err := rebalance.ExecuteRebalance(ctx, nil); return err },
		"GetImbalanceReport":      func() error { _, err := rebalance.GetImbalanceReport(ctx); return err },
	} {
		t.Run(op, func(t *testing.T) {
			var refusal *backend.ClusterOperationError
			if err := call(); !errors.As(err, &refusal) {
				t.Fatalf("err = %T %v, want *backend.ClusterOperationError", err, err)
			}
			if refusal.Op != op {
				t.Errorf("Op = %q, want %q", refusal.Op, op)
			}
		})
	}
}

// TestStandaloneRefusal_RunsAfterTheAccessChecks: a caller an access check
// refuses gets that check's answer on a standalone node, as before.
func TestStandaloneRefusal_RunsAfterTheAccessChecks(t *testing.T) {
	acme := tenant.WithTenantID(context.Background(), "acme")
	admin := standaloneAdmin(t)
	for op, call := range map[string]func() error{
		"StateHashes":     func() error { _, err := admin.StateHashes(acme, nil); return err },
		"WithdrawFeature": func() error { _, err := admin.WithdrawFeature(acme, "x"); return err },
	} {
		var denied *tenant.CrossTenantDeniedError
		if err := call(); !errors.As(err, &denied) {
			t.Errorf("%s as another tenant = %T %v, want *tenant.CrossTenantDeniedError", op, err, err)
		}
	}

	ctx := context.Background()
	gated := standaloneAdmin(t, WithJoinAttestation(mustJoinGate(t, cluster.JoinAttestationConfig{})))
	for op, call := range map[string]func() error{
		"MintJoinToken":      func() error { _, _, err := gated.MintJoinToken(ctx, "n", 0, false); return err },
		"ApproveJoinRequest": func() error { return gated.ApproveJoinRequest(ctx, "r", "n", false) },
	} {
		var required *JoinAttestationRequiredError
		if err := call(); !errors.As(err, &required) {
			t.Errorf("%s with the attestation gate = %T %v, want *JoinAttestationRequiredError", op, err, err)
		}
	}

	var reserved *UserRangeShardError
	if err := admin.StartShard(ctx, &StartShardRequest{ShardID: shard.UserMin}); !errors.As(err, &reserved) {
		t.Errorf("StartShard in the user range = %T %v, want *UserRangeShardError", err, err)
	}
}
