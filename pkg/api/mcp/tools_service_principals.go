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

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

// servicePrincipalTenantArg describes the optional tenant_id argument: the
// verbs act on the caller's own tenant, and naming another one is refused.
const servicePrincipalTenantArg = "Tenant whose service principals are addressed. Defaults to the caller's own tenant; naming another tenant is refused."

// servicePrincipalTools returns the qrdb_service_principal_* tools over the
// tenant service principal store.
func servicePrincipalTools(store serviceprincipal.Store) []serverTool {
	return []serverTool{
		{Tool: toolServicePrincipalCreate(), Perm: permission.ServicePrincipalsCreate, Handler: handleServicePrincipalCreate(store)},
		{Tool: toolServicePrincipalGet(), Perm: permission.ServicePrincipalsRead, Handler: handleServicePrincipalGet(store)},
		{Tool: toolServicePrincipalList(), Perm: permission.ServicePrincipalsList, Handler: handleServicePrincipalList(store)},
		{Tool: toolServicePrincipalDisable(), Perm: permission.ServicePrincipalsDisable, Handler: handleServicePrincipalDisable(store)},
		{Tool: toolServicePrincipalDelete(), Perm: permission.ServicePrincipalsDelete, Handler: handleServicePrincipalDelete(store)},
		{Tool: toolServicePrincipalBindCertificate(), Perm: permission.ServicePrincipalsBindCredential, Handler: handleServicePrincipalBindCertificate(store)},
		{Tool: toolServicePrincipalCreateClientCredential(), Perm: permission.ServicePrincipalsBindCredential, Handler: handleServicePrincipalCreateClientCredential(store)},
		{Tool: toolServicePrincipalUnbindCredential(), Perm: permission.ServicePrincipalsUnbindCredential, Handler: handleServicePrincipalUnbindCredential(store)},
	}
}

// servicePrincipalIDTool describes a tool that takes only the identifier.
func servicePrincipalIDTool(name, description string) mcp.Tool {
	return mcp.NewTool(name,
		mcp.WithDescription(description),
		mcp.WithString("id", mcp.Required(), mcp.Description("Service principal identifier.")),
	)
}

func toolServicePrincipalCreate() mcp.Tool {
	return mcp.NewTool("qrdb_service_principal_create",
		mcp.WithDescription("Create an active service principal. Refuses a name the tenant already holds. Returns the record."),
		mcp.WithString("name", mcp.Required(), mcp.Description("Service principal name, unique in the tenant.")),
		mcp.WithString("tenant_id", mcp.Description(servicePrincipalTenantArg)),
	)
}

func handleServicePrincipalCreate(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		name := mcp.ParseString(req, "name", "")
		if name == "" {
			return mcp.NewToolResultError((&RequiredParameterError{Parameter: "name"}).Error()), nil
		}
		p, err := store.Create(ctx, &serviceprincipal.CreateRequest{TenantID: mcp.ParseString(req, "tenant_id", ""), Name: name})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_service_principal_create", Err: err}
		}
		return toolJSONResult("qrdb_service_principal_create", p)
	}
}

func toolServicePrincipalGet() mcp.Tool {
	return servicePrincipalIDTool("qrdb_service_principal_get", "Return one service principal by its identifier.")
}

func handleServicePrincipalGet(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	return servicePrincipalByID("qrdb_service_principal_get", func(ctx context.Context, id string) (*serviceprincipal.ServicePrincipal, error) {
		return store.Get(ctx, id)
	})
}

func toolServicePrincipalList() mcp.Tool {
	return mcp.NewTool("qrdb_service_principal_list",
		mcp.WithDescription("List the tenant's service principals, one page at a time."),
		mcp.WithString("tenant_id", mcp.Description(servicePrincipalTenantArg)),
		mcp.WithNumber("page", mcp.Description("Page number, from 1.")),
		mcp.WithNumber("page_size", mcp.Description("Records per page.")),
	)
}

func handleServicePrincipalList(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		resp, err := store.List(ctx, &serviceprincipal.ListRequest{
			TenantID: mcp.ParseString(req, "tenant_id", ""),
			Page:     mcp.ParseInt(req, "page", 0),
			PageSize: mcp.ParseInt(req, "page_size", 0),
		})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_service_principal_list", Err: err}
		}
		return toolJSONResult("qrdb_service_principal_list", resp)
	}
}

func toolServicePrincipalDisable() mcp.Tool {
	return servicePrincipalIDTool("qrdb_service_principal_disable",
		"Disable a service principal: an ABAC policy that allows it by name stops applying, one that denies it keeps applying. Returns the record.")
}

func handleServicePrincipalDisable(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	return servicePrincipalByID("qrdb_service_principal_disable", func(ctx context.Context, id string) (*serviceprincipal.ServicePrincipal, error) {
		return store.Disable(ctx, id)
	})
}

func toolServicePrincipalDelete() mcp.Tool {
	return servicePrincipalIDTool("qrdb_service_principal_delete",
		"Delete a service principal for good. Its identifier is never used again.")
}

func handleServicePrincipalDelete(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError((&RequiredParameterError{Parameter: "id"}).Error()), nil
		}
		if _, err := store.Delete(ctx, id); err != nil {
			return nil, &ToolError{Tool: "qrdb_service_principal_delete", Err: err}
		}
		return toolJSONResult("qrdb_service_principal_delete", map[string]bool{"deleted": true})
	}
}

func toolServicePrincipalBindCertificate() mcp.Tool {
	return mcp.NewTool("qrdb_service_principal_bind_certificate",
		mcp.WithDescription("Bind a workload certificate to a service principal by the certificate's name and issuer. Refuses a pair the tenant already bound. Returns the record."),
		mcp.WithString("id", mcp.Required(), mcp.Description("Service principal identifier.")),
		mcp.WithString("name", mcp.Required(), mcp.Description("Name in the certificate's svc SPIFFE ID.")),
		mcp.WithString("issuer", mcp.Required(), mcp.Description("Hex SHA-256 of the SubjectPublicKeyInfo of the CA that issued the certificate.")),
	)
}

func handleServicePrincipalBindCertificate(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	const tool = "qrdb_service_principal_bind_certificate"
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, refusal := requiredStrings(req, "id", "name", "issuer")
		if refusal != nil {
			return refusal, nil
		}
		p, err := store.BindCertificate(ctx, &serviceprincipal.BindCertificateRequest{ID: args[0], Name: args[1], Issuer: args[2]})
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return toolJSONResult(tool, p)
	}
}

func toolServicePrincipalCreateClientCredential() mcp.Tool {
	return servicePrincipalIDTool("qrdb_service_principal_create_client_credential",
		"Create a client credential for a service principal. Returns the record, the client id and the secret; the secret is shown this once and cannot be read again.")
}

func handleServicePrincipalCreateClientCredential(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	const tool = "qrdb_service_principal_create_client_credential"
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, refusal := requiredStrings(req, "id")
		if refusal != nil {
			return refusal, nil
		}
		made, err := store.CreateClientCredential(ctx, args[0])
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return toolJSONResult(tool, made)
	}
}

func toolServicePrincipalUnbindCredential() mcp.Tool {
	return mcp.NewTool("qrdb_service_principal_unbind_credential",
		mcp.WithDescription("Remove one credential of a service principal. It proves the principal no more."),
		mcp.WithString("id", mcp.Required(), mcp.Description("Service principal identifier.")),
		mcp.WithString("credential_id", mcp.Required(), mcp.Description("Credential identifier, as the record lists it.")),
	)
}

func handleServicePrincipalUnbindCredential(store serviceprincipal.Store) mcpserver.ToolHandlerFunc {
	const tool = "qrdb_service_principal_unbind_credential"
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, refusal := requiredStrings(req, "id", "credential_id")
		if refusal != nil {
			return refusal, nil
		}
		if _, err := store.Unbind(ctx, args[0], args[1]); err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return toolJSONResult(tool, map[string]bool{"unbound": true})
	}
}

// requiredStrings returns the named arguments in order, or the tool-result
// error for the first one that is missing or empty.
func requiredStrings(req mcp.CallToolRequest, names ...string) ([]string, *mcp.CallToolResult) {
	args := make([]string, 0, len(names))
	for _, name := range names {
		v := mcp.ParseString(req, name, "")
		if v == "" {
			return nil, mcp.NewToolResultError((&RequiredParameterError{Parameter: name}).Error())
		}
		args = append(args, v)
	}
	return args, nil
}

// servicePrincipalByID serves a verb that takes the identifier and returns
// the record.
func servicePrincipalByID(tool string, verb func(context.Context, string) (*serviceprincipal.ServicePrincipal, error)) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError((&RequiredParameterError{Parameter: "id"}).Error()), nil
		}
		p, err := verb(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return toolJSONResult(tool, p)
	}
}
