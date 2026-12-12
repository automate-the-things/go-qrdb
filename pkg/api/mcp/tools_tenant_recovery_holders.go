// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mcp

import (
	"context"
	"encoding/hex"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/api/holderwire"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tenantRecoveryGenerateArgs are the arguments of the recovery generate tool.
type tenantRecoveryGenerateArgs struct {
	transport.TenantRecoveryGenerateRequest
}

func (a *tenantRecoveryGenerateArgs) tenant() string { return a.TenantID }

// tenantRecoveryHolderTools returns the tools of a tenant barrier's recovery
// domain: the holders of the recovery key that wraps the tenant root key.
// They take the tenant holder permissions; generate takes
// tenant_barrier:rekey because it redistributes key custody.
func tenantRecoveryHolderTools(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) []serverTool {
	tenantArgs := []mcp.ToolOption{argTenantID}
	return []serverTool{
		{Tool: withArgs("qrdb_tenant_barrier_recovery_officer_register", "Enrol a recovery holder of a tenant barrier.", tenantArgs, holderRegisterArgs()),
			Perm: permission.TenantBarrierOfficerRegister, Handler: handleTenantRecoveryRegister(svc, authorize)},
		{Tool: withArgs("qrdb_tenant_barrier_recovery_officer_list", "List a tenant barrier's recovery holders and their claim state.", tenantArgs),
			Perm: permission.TenantBarrierOfficerList, Handler: handleTenantRecoveryList(svc, authorize)},
		{Tool: withArgs("qrdb_tenant_barrier_recovery_share_claim_begin", "Issue a claim nonce to a tenant recovery holder. Requires the holder's mTLS client certificate.", tenantArgs, []mcp.ToolOption{argUsername}),
			Perm: permission.IdentityGated, Handler: handleTenantRecoveryClaimBegin(svc, authorize)},
		{Tool: withArgs("qrdb_tenant_barrier_recovery_share_claim_complete", "Deliver a tenant recovery holder's sealed share envelope, once. Requires the holder's mTLS client certificate.", tenantArgs, holderClaimCompleteArgs()),
			Perm: permission.IdentityGated, Handler: handleTenantRecoveryClaimComplete(svc, authorize)},
		{Tool: withArgs("qrdb_tenant_barrier_recovery_generate", "Split a fresh recovery key for a tenant barrier over its recovery holders.", tenantArgs, []mcp.ToolOption{
			mcp.WithNumber("threshold", mcp.Required(), mcp.Description("Recovery shares needed to recover the tenant barrier.")),
			argPolicy,
		}), Perm: permission.TenantBarrierRekey, Handler: handleTenantRecoveryGenerate(svc, authorize)},
	}
}

// handleTenantRecoveryRegister enrols a tenant recovery holder.
func handleTenantRecoveryRegister(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		in := &tenantRegisterArgs{}
		return tenantHolderCall(ctx, req, "qrdb_tenant_barrier_recovery_officer_register", permission.TenantBarrierOfficerRegister, authorize, in, func() (any, error) {
			rh, err := tenant.RecoveryHolders(svc)
			if err != nil {
				return nil, err
			}
			reg := service.HolderRegistration(ctx, holderwire.TenantRegisterFrom(&in.TenantOfficerRegisterRequest))
			result, err := rh.TenantBarrierRecoveryOfficerRegister(ctx, in.TenantID, &reg)
			if err != nil {
				return nil, err
			}
			return holderwire.TenantRegisterTo(result), nil
		})
	}
}

// handleTenantRecoveryList lists a tenant barrier's recovery holders.
func handleTenantRecoveryList(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		in := &tenantListArgs{}
		return tenantHolderCall(ctx, req, "qrdb_tenant_barrier_recovery_officer_list", permission.TenantBarrierOfficerList, authorize, in, func() (any, error) {
			rh, err := tenant.RecoveryHolders(svc)
			if err != nil {
				return nil, err
			}
			officers, err := rh.TenantBarrierRecoveryOfficerList(ctx, in.TenantID)
			if err != nil {
				return nil, err
			}
			return map[string]any{"officers": holderwire.StatusesTo(officers)}, nil
		})
	}
}

// handleTenantRecoveryClaimBegin opens a tenant recovery share claim.
func handleTenantRecoveryClaimBegin(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		const tool = "qrdb_tenant_barrier_recovery_share_claim_begin"
		in := &tenantClaimBeginArgs{}
		return tenantHolderCall(ctx, req, tool, permission.IdentityGated, authorize, in, func() (any, error) {
			rh, err := tenant.RecoveryHolders(svc)
			if err != nil {
				return nil, err
			}
			thumbprint, err := mcpCertThumbprint(ctx, tool)
			if err != nil {
				return nil, err
			}
			challenge, err := rh.TenantBarrierRecoveryShareClaimBegin(ctx, in.TenantID, in.Username, thumbprint)
			if err != nil {
				return nil, err
			}
			return transport.ShareClaimBeginResponse{NonceHex: hex.EncodeToString(challenge.Nonce), ExpiresAt: challenge.ExpiresAt}, nil
		})
	}
}

// handleTenantRecoveryClaimComplete completes a tenant recovery share claim.
func handleTenantRecoveryClaimComplete(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		const tool = "qrdb_tenant_barrier_recovery_share_claim_complete"
		in := &tenantClaimCompleteArgs{}
		return tenantHolderCall(ctx, req, tool, permission.IdentityGated, authorize, in, func() (any, error) {
			rh, err := tenant.RecoveryHolders(svc)
			if err != nil {
				return nil, err
			}
			thumbprint, err := mcpCertThumbprint(ctx, tool)
			if err != nil {
				return nil, err
			}
			result, err := rh.TenantBarrierRecoveryShareClaimComplete(ctx, in.TenantID, in.Username, in.NonceHex, in.Signature, thumbprint)
			if err != nil {
				return nil, err
			}
			return transport.ShareClaimCompleteResponse{ShareIndex: result.ShareIndex, Envelope: result.Envelope}, nil
		})
	}
}

// handleTenantRecoveryGenerate splits a recovery key over a tenant barrier's
// recovery holders.
func handleTenantRecoveryGenerate(svc tenant.TenantServicer, authorize tenantScopeAuthorizer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		in := &tenantRecoveryGenerateArgs{}
		return tenantHolderCall(ctx, req, "qrdb_tenant_barrier_recovery_generate", permission.TenantBarrierRekey, authorize, in, func() (any, error) {
			if err := holderwire.CheckRecoveryThreshold(in.Threshold); err != nil {
				return nil, err
			}
			rh, err := tenant.RecoveryHolders(svc)
			if err != nil {
				return nil, err
			}
			res, err := rh.TenantBarrierRecoveryGenerate(ctx, in.TenantID, in.Threshold, seal.FactorPolicy(in.Policy))
			if err != nil {
				return nil, err
			}
			return holderwire.RecoveryKeysTo(res), nil
		})
	}
}
