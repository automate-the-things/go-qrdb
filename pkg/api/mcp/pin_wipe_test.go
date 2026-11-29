// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcp

import (
	"context"
	"errors"
	"testing"

	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/pinwipe"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

var errPINWipeRefused = errors.New("refused")

// pinWipeBarrierSvc refuses every SO-gated barrier call, so a handler runs
// to its service call and back out through its error path.
type pinWipeBarrierSvc struct {
	service.BarrierServicer
}

func (pinWipeBarrierSvc) BarrierInitializePrecondition(context.Context) error { return nil }

func (pinWipeBarrierSvc) BarrierRekeyStart(context.Context, seal.QuorumDomain, int, seal.FactorPolicy, string) (*service.QuorumRoundInfo, error) {
	return nil, errPINWipeRefused
}

func (pinWipeBarrierSvc) BarrierOfficerRevoke(context.Context, seal.QuorumDomain, string, int, string) (*service.QuorumRoundInfo, error) {
	return nil, errPINWipeRefused
}

type pinWipeCeremonySvc struct {
	service.CeremonyServicer
}

func (pinWipeCeremonySvc) CeremonyInitialize(context.Context, ceremony.CeremonyCA, *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	return nil, errPINWipeRefused
}

func (pinWipeCeremonySvc) CeremonySignCSR(context.Context, string, string, string, string) (*service.CeremonySignCSRResult, error) {
	return nil, errPINWipeRefused
}

type pinWipeOnboardingSvc struct {
	service.TenantOnboardingServicer
}

func (pinWipeOnboardingSvc) OnboardTenant(context.Context, *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	return nil, errPINWipeRefused
}

// TestMCPHandlers_WipeDecodedPINs drives every MCP tool that decodes a PIN
// through its real handler and checks each decoded PIN buffer was handed to
// pinwipe.Wipe and is zero after the call, on the refusal path (the
// handlers' deferred wipe covers success the same way).
func TestMCPHandlers_WipeDecodedPINs(t *testing.T) {
	barrier := pinWipeBarrierSvc{}
	cases := []struct {
		name    string
		handler mcpserver.ToolHandlerFunc
		args    map[string]any
		want    int
	}{
		{"barrier_initialize", handleBarrierInitialize(barrier, nil),
			map[string]any{"secret": "s3cret", "so_pin": "1111", "user_pin": "2222"}, 2},
		{"barrier_change_passphrase", handleBarrierChangePassphrase(barrier, nil),
			map[string]any{"current": "a", "next": "b", "so_pin": "1111"}, 1},
		{"barrier_seal", handleBarrierSeal(barrier, nil),
			map[string]any{"so_pin_b64": "MTExMQ=="}, 1},
		{"barrier_shamir_initialize", handleBarrierShamirInitialize(barrier, nil),
			map[string]any{"threshold": 2, "total_shares": 3, "so_pin": "1111", "user_pin": "2222"}, 2},
		{"barrier_recovery_generate", handleBarrierRecoveryGenerate(barrier, nil),
			map[string]any{"threshold": 2, "so_pin": "1111"}, 1},
		{"barrier_rekey_start", handleRekeyStart(barrier),
			map[string]any{"domain": "unseal", "threshold": 2, "so_pin": "1111"}, 1},
		{"barrier_officer_revoke", handleOfficerRevoke(barrier),
			map[string]any{"domain": "unseal", "username": "alice", "so_pin": "1111"}, 1},
		{"ceremony_initialize", handleCeremonyInitialize(pinWipeCeremonySvc{}, nil),
			map[string]any{"so_pin": "1111", "user_pin": "2222"}, 2},
		{"ceremony_sign_csr", handleCeremonySignCSR(pinWipeCeremonySvc{}),
			map[string]any{"username": "so", "so_pin": "1111", "csr_pem": "csr", "role": "node"}, 1},
		{"tenant_create", handleTenantCreate(pinWipeOnboardingSvc{}),
			map[string]any{"id": "t1", "name": "T1", "so_pin": "1111"}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &pinwipe.Recorder{}
			ctx := pinwipe.With(context.Background(), rec)
			req := buildCallToolRequest(t, "qrdb_"+tc.name, tc.args)
			res, err := tc.handler(ctx, req)
			if err == nil && (res == nil || !res.IsError) {
				t.Fatalf("handler succeeded against a refusing service: %+v", res)
			}
			n, zero := rec.AllZero()
			if n != tc.want {
				t.Fatalf("wiped %d PIN buffers, want %d", n, tc.want)
			}
			if !zero {
				t.Fatal("a decoded PIN buffer is not zero after the call")
			}
		})
	}
}

// TestPINArg_ReturnsCallerOwnedBytes pins pinArg's contract: the bytes are
// returned, not wiped, so the handler (not the decoder) wipes them after use.
func TestPINArg_ReturnsCallerOwnedBytes(t *testing.T) {
	req := buildCallToolRequest(t, "tool", map[string]any{"so_pin": "1234"})
	pin, err := pinArg(req, "so_pin")
	if err != nil || string(pin) != "1234" {
		t.Fatalf("pinArg = %q, %v", string(pin), err)
	}
}
