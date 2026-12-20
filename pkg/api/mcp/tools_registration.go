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
	"encoding/json"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// toolNameRegister is the public self-registration tool, publicverbs
// VerbRegister's MCP name.
const toolNameRegister = "qrdb_register"

// registrationTools returns the public self-registration tool. It is
// always served: a node without a registration service is invite_only and
// refuses like an invite_only tenant.
func registrationTools(reg service.RegistrationServicer) []serverTool {
	return []serverTool{
		{Tool: toolRegister(), Perm: permission.Public, Handler: handleRegister(reg)},
	}
}

// toolRegister defines the qrdb_register tool schema.
func toolRegister() mcp.Tool {
	return mcp.NewTool(toolNameRegister,
		mcp.WithDescription("Create your own account in a tenant whose registration mode is open, with a key of your own. Present the tenant, a username, and a certificate signing request for your key; you receive the built-in user role and a certificate signed by the tenant's CA, unless the tenant's registration gate makes the account pending. An invite_only, unknown or inactive tenant refuses with one error. No credential is needed."),
		mcp.WithString("tenant_id",
			mcp.Required(),
			mcp.Description("The tenant to register in."),
		),
		mcp.WithString("username",
			mcp.Required(),
			mcp.Description("The new account's username."),
		),
		mcp.WithString("email",
			mcp.Description("Optional email address."),
		),
		mcp.WithString("name",
			mcp.Description("Optional display name."),
		),
		mcp.WithString("csr_pem",
			mcp.Required(),
			mcp.Description("A PEM certificate signing request for your own key."),
		),
		mcp.WithString("cert_pem",
			mcp.Description("Optional: your own PEM certificate over the CSR's key, leaf first; it must chain to the tenant's trust anchors."),
		),
		mcp.WithString("chain_pem",
			mcp.Description("Optional PEM intermediates for cert_pem."),
		),
	)
}

// registerResult is qrdb_register's result. Certificate is absent when a
// RegistrationGate made the account pending.
type registerResult struct {
	UserID      uint64              `json:"userID,string"`
	Username    string              `json:"username"`
	TenantID    string              `json:"tenantID"`
	Pending     bool                `json:"pending"`
	Certificate *enrolledCertResult `json:"certificate,omitempty"`
}

// handleRegister returns the qrdb_register handler. RegistrationService
// enforces the tenant's registration mode.
func handleRegister(reg service.RegistrationServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if reg == nil {
			return nil, &ToolError{Tool: toolNameRegister, Err: service.ErrRegistrationClosed}
		}
		res, err := reg.Register(ctx, &service.RegistrationRequest{
			TenantID: mcp.ParseString(req, "tenant_id", ""),
			Username: mcp.ParseString(req, "username", ""),
			Email:    mcp.ParseString(req, "email", ""),
			Name:     mcp.ParseString(req, "name", ""),
			CSRPEM:   []byte(mcp.ParseString(req, "csr_pem", "")),
			CertPEM:  []byte(mcp.ParseString(req, "cert_pem", "")),
			ChainPEM: []byte(mcp.ParseString(req, "chain_pem", "")),
		})
		if err != nil {
			return nil, &ToolError{Tool: toolNameRegister, Err: err}
		}
		out := registerResult{UserID: res.UserID, Username: res.Username, TenantID: res.TenantID, Pending: res.Pending}
		if e := res.Certificate; e != nil {
			out.Certificate = &enrolledCertResult{
				UserID:     e.UserID,
				Username:   e.Username,
				TenantID:   e.TenantID,
				CertPEM:    string(e.CertPEM),
				Serial:     e.Serial,
				Thumbprint: e.Thumbprint,
				NotAfter:   e.NotAfter,
			}
		}
		data, jsonErr := json.Marshal(out)
		if jsonErr != nil {
			return nil, &ToolError{Tool: toolNameRegister, Err: jsonErr}
		}
		return mcp.NewToolResultText(string(data)), nil
	}
}
