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
	"bytes"
	"context"
	"encoding/json"
	"math"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantTools returns the MCP tool registrations for tenant lifecycle
// management: create, get, list, update, delete, and quota management.
func tenantTools(svc tenant.TenantServicer, onboarding service.TenantOnboardingServicer, reg service.RegistrationServicer, mw *authmw.AuthMiddleware) []serverTool {
	return []serverTool{
		{Tool: toolTenantCreate(), Perm: permission.TenantsCreate, Handler: handleTenantCreate(onboarding, mw)},
		{Tool: toolTenantGet(), Perm: permission.TenantsRead, Handler: handleTenantGet(svc, mw)},
		{Tool: toolTenantList(), Perm: permission.TenantsList, Handler: handleTenantList(svc, mw)},
		{Tool: toolTenantUpdate(), Perm: permission.TenantsUpdate, Handler: handleTenantUpdate(svc, mw)},
		{Tool: toolTenantDelete(), Perm: permission.TenantsDelete, Handler: handleTenantDelete(svc, mw)},
		{Tool: toolTenantUpdateQuotas(), Perm: permission.TenantsSetQuotas, Handler: handleTenantUpdateQuotas(svc, mw)},
		{Tool: toolTenantUpdateEntitlements(), Perm: permission.TenantsSetEntitlements, Handler: handleTenantUpdateEntitlements(svc, mw)},
		{Tool: toolTenantSetRegistration(), Perm: permission.TenantsSetRegistration, Handler: handleTenantSetRegistration(svc, reg, mw)},
		{Tool: toolTenantGetRegistration(), Perm: permission.TenantsRead, Handler: handleTenantGetRegistration(svc, reg, mw)},
		{Tool: toolTenantListDeleted(), Perm: permission.TenantsListDeleted, Handler: handleTenantListDeleted(svc)},
		{Tool: toolTenantReconcileDeleted(), Perm: permission.TenantsReconcileDeleted, Handler: handleTenantReconcileDeleted(svc)},
	}
}

// toolTenantListDeleted defines the qrdb_tenant_list_deleted tool schema.
func toolTenantListDeleted() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_list_deleted",
		mcp.WithDescription("Return one page of retired tenant ids with their deletion records, in ascending id order. A deleted tenant id can never be used again."),
		mcp.WithNumber("page_size",
			mcp.Description("Records per page. 0 or absent uses the server default; larger than the server maximum is served at the maximum."),
		),
		mcp.WithString("page_token",
			mcp.Description("The next_page_token of the previous page. Absent for the first page."),
		),
	)
}

// handleTenantListDeleted returns a tool handler that pages through retired
// tenant ids.
func handleTenantListDeleted(svc tenant.TenantServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		page, err := svc.ListDeletedTenants(ctx, mcp.ParseString(req, "page_token", ""), mcp.ParseInt(req, "page_size", 0))
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_list_deleted", Err: err}
		}
		data, jsonErr := json.Marshal(page)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_list_deleted", Err: jsonErr}
		}
		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantReconcileDeleted defines the qrdb_tenant_reconcile_deleted tool
// schema.
func toolTenantReconcileDeleted() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_reconcile_deleted",
		mcp.WithDescription("Remove, from the node serving the request, the on-disk residue of every retired tenant id. Never removes a directory a live tenant claims; reports what it reclaimed and what it left in place."),
	)
}

// handleTenantReconcileDeleted returns a tool handler that runs the
// deleted-tenant reconcile on this node.
func handleTenantReconcileDeleted(svc tenant.TenantServicer) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		report, err := svc.ReconcileDeletedTenants(ctx)
		// A pass that failed only for some ids answers with its report, whose
		// failed list names them; only a guard failure is a tool error.
		if rerr := tenant.ReconcileResponseError(report, err); rerr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_reconcile_deleted", Err: rerr}
		}
		data, jsonErr := json.Marshal(report)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_reconcile_deleted", Err: jsonErr}
		}
		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantCreate defines the qrdb_tenant_create tool schema.
func toolTenantCreate() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_create",
		mcp.WithDescription("Create a new tenant with the given ID, name, and optional isolation type."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The unique tenant identifier."),
		),
		mcp.WithString("name",
			mcp.Required(),
			mcp.Description("The human-readable tenant name."),
		),
		mcp.WithString("isolation_type",
			mcp.Description("Isolation strategy: 'barrier' (default) or 'prefix'."),
		),
		mcp.WithBoolean("barrier_auto_unseal",
			mcp.Description("Opt a dedicated-isolation tenant (barrier/volume) into the system-managed auto-unseal key-management mode (entitlement-gated). Default false = self-managed."),
		),
		mcp.WithString("volume_pool",
			mcp.Description("The named volume pool an IsolationVolume/IsolationRaft tenant is placed on. Empty (default) uses the tenant's default pool, the first entry of its AllowedVolumePools."),
		),
		mcp.WithString("plan",
			mcp.Description("The id of the plan of the deployment's catalogue the tenant is created under; needs tenants:set_plan. Empty (default) creates it with the deployment's defaults."),
		),
		mcp.WithString("admin_username",
			mcp.Required(),
			mcp.Description("The tenant's first admin. A tenant is created with its first admin's login credential, or not at all."),
		),
		mcp.WithString("admin_csr_pem",
			mcp.Description("The admin's PEM certificate signing request, signed by the tenant's own CA; the admin keeps its key. Exactly one of this and admin_cert_pem."),
		),
		mcp.WithString("admin_cert_pem",
			mcp.Description("The admin's own PEM certificate, leaf first; it must chain to one of trust_anchors_pem."),
		),
		mcp.WithString("admin_chain_pem",
			mcp.Description("Optional PEM intermediates for admin_cert_pem."),
		),
		mcp.WithString("trust_anchors_pem",
			mcp.Description("A PEM bundle of CA certificates to register as the tenant's trust anchors."),
		),
		mcp.WithString("so_username",
			mcp.Description("The tenant's optional security officer, enrolled with the so role alone. Given with so_pin and exactly one of so_csr_pem and so_cert_pem, or not at all; under strict separation of duties it must differ from the admin by name and by key; otherwise the admin may be named the SO, by name and key together."),
		),
		mcp.WithString("so_csr_pem",
			mcp.Description("The SO's PEM certificate signing request, signed like the admin's. Exactly one of this and so_cert_pem."),
		),
		mcp.WithString("so_cert_pem",
			mcp.Description("The SO's own PEM certificate, leaf first; it must chain to one of trust_anchors_pem."),
		),
		mcp.WithString("so_chain_pem",
			mcp.Description("Optional PEM intermediates for so_cert_pem."),
		),
		mcp.WithString("so_pin",
			mcp.Description("The SO's PIN, the second factor the SO gate asks for."),
		),
		mcp.WithString("placement_policy",
			mcp.Description("An optional signed placement policy at epoch 1, as JSON, signed by the admin's key. An invalid one creates nothing."),
		),
	)
}

// tenantCreateStringArgs are qrdb_tenant_create's string arguments: each,
// when present, must be a JSON string.
var tenantCreateStringArgs = []string{
	"id", "name", "isolation_type", "volume_pool", "plan", "admin_username",
	"admin_csr_pem", "admin_cert_pem", "admin_chain_pem", "trust_anchors_pem",
	"so_username", "so_csr_pem", "so_cert_pem", "so_chain_pem", "so_pin",
	"placement_policy",
}

// tenantCreateResult is qrdb_tenant_create's result: the tenant, its first
// admin's credential and, when one was given, its SO's. There is never a
// private key.
type tenantCreateResult struct {
	Tenant *tenant.TenantInfo         `json:"tenant"`
	Admin  tenantAdminCredentialJSON  `json:"admin"`
	SO     *tenantAdminCredentialJSON `json:"so,omitempty"`
}

// tenantAdminCredentialJSON is a tenant's first admin as onboarding left it.
type tenantAdminCredentialJSON struct {
	UserID            uint64 `json:"user_id,omitempty,string"`
	Username          string `json:"username"`
	CertPEM           string `json:"cert_pem"`
	Serial            string `json:"serial,omitempty"`
	Thumbprint        string `json:"thumbprint"`
	AwaitsBarrierInit bool   `json:"awaits_barrier_init,omitempty"`
}

// credentialJSON renders an account onboarding enrolled.
func credentialJSON(c service.TenantAdminCredential) tenantAdminCredentialJSON {
	return tenantAdminCredentialJSON{
		UserID:            c.UserID,
		Username:          c.Username,
		CertPEM:           string(c.CertPEM),
		Serial:            c.Serial,
		Thumbprint:        c.Thumbprint,
		AwaitsBarrierInit: c.AwaitsBarrierInit,
	}
}

// handleTenantCreate returns a tool handler that onboards a new tenant with
// its first admin.
func handleTenantCreate(svc service.TenantOnboardingServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if svc == nil {
			return nil, &ToolError{Tool: "qrdb_tenant_create", Err: &service.TenantOnboardingNotConfiguredError{}}
		}
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}

		name := mcp.ParseString(req, "name", "")
		if name == "" {
			return mcp.NewToolResultError("name is required"), nil
		}

		// A string argument sent as another JSON type is refused, never read
		// as omitted: mcp.ParseString answers "" for it, and an omitted
		// placement policy creates the tenant unrestricted.
		for _, arg := range tenantCreateStringArgs {
			if _, _, argErr := stringArg(req, arg); argErr != nil {
				return mcp.NewToolResultError(argErr.Error()), nil
			}
		}
		if policy, present, _ := stringArg(req, "placement_policy"); present && policy == "" {
			return mcp.NewToolResultError((&ToolArgumentError{Argument: "placement_policy", Reason: "must not be empty"}).Error()), nil
		}
		plan := mcp.ParseString(req, "plan", "")
		// A plan raises or lowers the tenant's limits: naming one needs
		// tenants:set_plan beside the tenants:create the tool check made.
		if plan != "" {
			if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_create", mw, id, permission.TenantsSetPlan); refusal != nil {
				return refusal, nil
			}
		}

		result, err := svc.OnboardTenant(ctx, &service.OnboardTenantRequest{
			ID:                id,
			Name:              name,
			IsolationType:     tenant.IsolationType(mcp.ParseString(req, "isolation_type", "")),
			BarrierAutoUnseal: mcp.ParseBoolean(req, "barrier_auto_unseal", false),
			VolumePool:        mcp.ParseString(req, "volume_pool", ""),
			Plan:              plan,
			AdminUsername:     mcp.ParseString(req, "admin_username", ""),
			AdminCSRPEM:       []byte(mcp.ParseString(req, "admin_csr_pem", "")),
			AdminCertPEM:      []byte(mcp.ParseString(req, "admin_cert_pem", "")),
			AdminChainPEM:     []byte(mcp.ParseString(req, "admin_chain_pem", "")),
			TrustAnchorsPEM:   []byte(mcp.ParseString(req, "trust_anchors_pem", "")),
			SOUsername:        mcp.ParseString(req, "so_username", ""),
			SOCSRPEM:          []byte(mcp.ParseString(req, "so_csr_pem", "")),
			SOCertPEM:         []byte(mcp.ParseString(req, "so_cert_pem", "")),
			SOChainPEM:        []byte(mcp.ParseString(req, "so_chain_pem", "")),
			SOPIN:             []byte(mcp.ParseString(req, "so_pin", "")),
			PlacementPolicy:   []byte(mcp.ParseString(req, "placement_policy", "")),
		})
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_create", Err: err}
		}

		out := tenantCreateResult{
			Tenant: result.Tenant,
			Admin:  credentialJSON(result.Admin),
		}
		if result.SO != nil {
			so := credentialJSON(*result.SO)
			out.SO = &so
		}
		data, jsonErr := json.Marshal(out)
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_create", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantGet defines the qrdb_tenant_get tool schema.
func toolTenantGet() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_get",
		mcp.WithDescription("Retrieve tenant metadata by ID."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID to retrieve."),
		),
	)
}

// handleTenantGet returns a tool handler that retrieves a tenant by ID.
// tenantRefusalJSON mirrors pkg/api/rest/handlers_tenants.go's tenantRefusal:
// the wire shape of a tenant.Refusal.
type tenantRefusalJSON struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// tenantInfoJSON is the wire shape for a tenant returned over MCP.
// tenant.TenantInfo.Refusal is typed error and tagged json:"-" (an error
// has no fixed shape to marshal), so json.Marshal(info) alone never
// carries it -- the same reason pkg/api/rest/handlers_tenants.go builds
// its own tenantResponse rather than marshaling *tenant.TenantInfo
// directly. This rebuilds the same "refusal" field from tenant.RefusalOf
// for MCP's wire, which otherwise silently dropped it. NotEnforced is an
// answer of the node and no part of the record, so it is named here too.
type tenantInfoJSON struct {
	*tenant.TenantInfo
	NotEnforced []string           `json:"not_enforced,omitempty"`
	Refusal     *tenantRefusalJSON `json:"refusal,omitempty"`
}

// tenantInfoToJSON converts info to its MCP wire shape, carrying its
// refusal (if any) as "refusal" rather than losing it to TenantInfo's own
// json:"-" tag.
func tenantInfoToJSON(info *tenant.TenantInfo) *tenantInfoJSON {
	if info == nil {
		return nil
	}
	out := &tenantInfoJSON{TenantInfo: info, NotEnforced: info.NotEnforced}
	if r := tenant.RefusalOf(info.Refusal); r != nil {
		out.Refusal = &tenantRefusalJSON{Code: r.Code, Message: r.Message}
	}
	return out
}

// tenantInfosToJSON converts a slice the same way, for qrdb_tenant_list.
func tenantInfosToJSON(infos []tenant.TenantInfo) []*tenantInfoJSON {
	out := make([]*tenantInfoJSON, len(infos))
	for i := range infos {
		out[i] = tenantInfoToJSON(&infos[i])
	}
	return out
}

func handleTenantGet(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_get", mw, id, permission.TenantsRead); refusal != nil {
			return refusal, nil
		}

		info, err := svc.GetTenant(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_get", Err: err}
		}

		data, jsonErr := json.Marshal(tenantInfoToJSON(info))
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_get", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantList defines the qrdb_tenant_list tool schema.
func toolTenantList() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_list",
		mcp.WithDescription("Return metadata for the tenants the caller may list, optionally narrowed to one status."),
		mcp.WithString("status",
			mcp.Description("Only tenants in this status: active, suspended or disabled. Absent lists every status. Deleted tenants are not a status: list them with qrdb_tenant_list_deleted."),
		),
	)
}

// handleTenantList returns a tool handler that lists every tenant to a caller
// holding tenants:list:cross, and the caller's own tenant only to anyone else.
func handleTenantList(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		tenants, err := svc.ListTenants(ctx)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_list", Err: err}
		}
		if mw != nil {
			if tenants, err = mw.FilterTenantList(ctx, tenants); err != nil {
				return authzToolError(err), nil
			}
		}
		if tenants, err = tenant.FilterByStatus(tenants, tenant.Status(mcp.ParseString(req, "status", ""))); err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_list", Err: err}
		}

		data, jsonErr := json.Marshal(tenantInfosToJSON(tenants))
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_list", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantUpdate defines the qrdb_tenant_update tool schema.
func toolTenantUpdate() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_update",
		mcp.WithDescription("Apply a partial update to an existing tenant. Only non-empty fields are changed."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID to update."),
		),
		mcp.WithString("name",
			mcp.Description("New display name for the tenant."),
		),
		mcp.WithString("isolation_type",
			mcp.Description("New isolation strategy: 'barrier' or 'prefix'."),
		),
		mcp.WithString("description",
			mcp.Description("New free-text description. Left unchanged when absent; an empty string clears it."),
		),
		mcp.WithString("status",
			mcp.Description("New operational status: 'active', 'suspended' or 'disabled'. Needs tenants:set_status; left unchanged when absent."),
		),
		mcp.WithString("metadata",
			mcp.Description(`JSON object of string key/value pairs replacing the whole metadata map, e.g. {"env":"prod"}. Left unchanged when absent; use clear_metadata to remove every entry.`),
		),
		mcp.WithBoolean("clear_metadata",
			mcp.Description("Remove every metadata entry. Ignored when metadata is given."),
		),
	)
}

// parseTenantPatchArgs reads the description, status, metadata and
// clear_metadata arguments onto patch. An absent argument leaves its field
// nil (unchanged).
func parseTenantPatchArgs(req mcp.CallToolRequest, patch *tenant.TenantPatch) error {
	if raw, present := req.GetArguments()["description"]; present && raw != nil {
		desc, ok := raw.(string)
		if !ok {
			return &ToolArgumentError{Argument: "description", Reason: "must be a string"}
		}
		patch.Description = &desc
	}
	if raw, present := req.GetArguments()["status"]; present && raw != nil {
		s, ok := raw.(string)
		if !ok {
			return &ToolArgumentError{Argument: "status", Reason: "must be a string"}
		}
		status := tenant.Status(s)
		patch.Status = &status
	}
	metadata, err := parseAttributesArg(req, "metadata")
	if err != nil {
		return err
	}
	switch {
	case metadata != nil:
		patch.Metadata = metadata
	case mcp.ParseBoolean(req, "clear_metadata", false):
		patch.Metadata = map[string]string{}
	}
	return nil
}

// handleTenantUpdate returns a tool handler that applies a partial update to a tenant.
func handleTenantUpdate(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		patch := tenant.TenantPatch{
			Name:          mcp.ParseString(req, "name", ""),
			IsolationType: tenant.IsolationType(mcp.ParseString(req, "isolation_type", "")),
		}
		if err := parseTenantPatchArgs(req, &patch); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
		if refusal := tenantRequestRefusal("qrdb_tenant_update", mw, id, func(mw *authmw.AuthMiddleware) error {
			return mw.AuthorizeTenantUpdate(ctx, id, patch)
		}); refusal != nil {
			return refusal, nil
		}

		info, err := svc.UpdateTenant(ctx, id, patch)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update", Err: err}
		}

		data, jsonErr := json.Marshal(tenantInfoToJSON(info))
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantDelete defines the qrdb_tenant_delete tool schema.
func toolTenantDelete() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_delete",
		mcp.WithDescription("Remove a tenant and its metadata. This operation is irreversible."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID to delete."),
		),
	)
}

// handleTenantDelete returns a tool handler that removes a tenant.
func handleTenantDelete(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_delete", mw, id, permission.TenantsDelete); refusal != nil {
			return refusal, nil
		}

		if err := svc.DeleteTenant(ctx, id); err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_delete", Err: err}
		}

		return mcp.NewToolResultText(`{"deleted":true}`), nil
	}
}

// toolTenantUpdateQuotas defines the qrdb_tenant_update_quotas tool schema.
func toolTenantUpdateQuotas() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_update_quotas",
		mcp.WithDescription("Set resource quotas for an existing tenant. A quota left out is the deployment's default, 0 is none and -1 is unlimited."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID to update quotas for."),
		),
		mcp.WithNumber("max_databases",
			mcp.Description("Maximum number of databases. -1 = unlimited."),
		),
		mcp.WithNumber("max_raft_groups",
			mcp.Description("Maximum number of Raft groups. -1 = unlimited."),
		),
		mcp.WithNumber("max_replicas_per_group",
			mcp.Description("Maximum replication factor per dedicated-raft database. -1 = unlimited."),
		),
		mcp.WithNumber("max_total_replicas",
			mcp.Description("Maximum aggregate replicas across all the tenant's raft groups. -1 = unlimited."),
		),
		mcp.WithNumber("max_collections",
			mcp.Description("Maximum number of collections. -1 = unlimited."),
		),
		mcp.WithNumber("max_keys",
			mcp.Description("Maximum number of keys. -1 = unlimited."),
		),
		mcp.WithNumber("max_storage_bytes",
			mcp.Description("Maximum storage in bytes. -1 = unlimited."),
		),
		mcp.WithNumber("max_database_size_bytes",
			mcp.Description("Maximum size in bytes of any single database. -1 = unlimited."),
		),
		mcp.WithNumber("max_users",
			mcp.Description("Maximum number of users. -1 = unlimited."),
		),
		mcp.WithNumber("max_roles",
			mcp.Description("Maximum number of roles. -1 = unlimited."),
		),
		mcp.WithNumber("max_certificates",
			mcp.Description("Maximum number of certificates. -1 = unlimited."),
		),
		mcp.WithNumber("max_backups",
			mcp.Description("Maximum number of backups. -1 = unlimited."),
		),
		mcp.WithNumber("max_vector_dims",
			mcp.Description("Maximum vector dimensionality. -1 = unlimited."),
		),
		mcp.WithNumber("max_ts_metrics",
			mcp.Description("Maximum number of time-series metrics. -1 = unlimited."),
		),
		mcp.WithNumber("system_barrier_quota",
			mcp.Description("Bytes an isolated tenant may use of the shared system barrier. 0 = unavailable, -1 = unlimited."),
		),
		mcp.WithNumber("max_dedicated_wal_groups",
			mcp.Description("Maximum dedicated-raft groups the tenant may opt into a per-tenant-key WAL. -1 = unlimited."),
		),
		mcp.WithNumber("max_sqlite_databases",
			mcp.Description("Maximum SQLite databases the tenant may hold in the sqlite-vfs page store (a soft bound). -1 = unlimited."),
		),
		mcp.WithObject("layers",
			mcp.Description("Limits of the layers above go-qrdb: an object of limit name to whole number, 0 = none, -1 = unlimited. A name that is left out keeps the value the tenant has."),
		),
	)
}

// tenantQuotas reads the limits of a quota update. A limit that was not given
// stays absent, which is the deployment's default.
func tenantQuotas(req mcp.CallToolRequest) (*quota.Quotas, error) {
	q := &quota.Quotas{}
	for _, limit := range []struct {
		key   string
		field **int64
	}{
		{"max_databases", &q.MaxDatabases},
		{"max_raft_groups", &q.MaxRaftGroups},
		{"max_replicas_per_group", &q.MaxReplicasPerGroup},
		{"max_total_replicas", &q.MaxTotalReplicas},
		{"max_collections", &q.MaxCollections},
		{"max_keys", &q.MaxKeys},
		{"max_storage_bytes", &q.MaxStorageBytes},
		{"max_database_size_bytes", &q.MaxDatabaseSizeBytes},
		{"max_users", &q.MaxUsers},
		{"max_roles", &q.MaxRoles},
		{"max_certificates", &q.MaxCertificates},
		{"max_backups", &q.MaxBackups},
		{"max_vector_dims", &q.MaxVectorDims},
		{"max_ts_metrics", &q.MaxTSMetrics},
		{"system_barrier_quota", &q.SystemBarrierQuota},
		{"max_dedicated_wal_groups", &q.MaxDedicatedWALGroups},
		{"max_sqlite_databases", &q.MaxSQLiteDatabases},
	} {
		value, given, err := optionalNumber(req, limit.key)
		if err != nil {
			return nil, err
		}
		if !given {
			continue
		}
		if value != math.Trunc(value) || math.Abs(value) >= math.MaxInt64 {
			return nil, &ToolArgumentError{Argument: limit.key, Reason: "must be a whole number"}
		}
		*limit.field = new(int64(value))
	}
	layers, err := tenantLayerLimits(req)
	if err != nil {
		return nil, err
	}
	q.Layers = layers
	return q, nil
}

// maxExactNumber is the first whole number a JSON number read as a float64
// does not tell from its neighbour.
const maxExactNumber = 1 << 53

// tenantLayerLimits reads the "layers" argument of a quota update, nil when it
// is not given. A number that would not be stored as it was written is refused.
func tenantLayerLimits(req mcp.CallToolRequest) (map[string]int64, error) {
	raw, given := req.GetArguments()["layers"]
	if !given || raw == nil {
		return nil, nil
	}
	named, ok := raw.(map[string]any)
	if !ok {
		return nil, &ToolArgumentError{Argument: "layers", Reason: "must be an object of limit name to whole number"}
	}
	layers := make(map[string]int64, len(named))
	for name, v := range named {
		value, isNumber := v.(float64)
		if !isNumber || value != math.Trunc(value) {
			return nil, &ToolArgumentError{Argument: "layers." + name, Reason: "must be a whole number"}
		}
		if math.Abs(value) >= maxExactNumber {
			return nil, &ToolArgumentError{Argument: "layers." + name, Reason: "must be below 2^53; use -1 for unlimited"}
		}
		layers[name] = int64(value)
	}
	return layers, nil
}

// tenantLayerEntitlements reads the "layers" argument of an entitlement
// update, nil when it is not given.
func tenantLayerEntitlements(req mcp.CallToolRequest) (map[string]quota.EntitlementValue, error) {
	raw, given := req.GetArguments()["layers"]
	if !given || raw == nil {
		return nil, nil
	}
	refusal := &ToolArgumentError{
		Argument: "layers",
		Reason:   `must be an object of entitlement name to {"granted": true|false} or {"names": [...]}`,
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, refusal
	}
	var layers map[string]quota.EntitlementValue
	dec := json.NewDecoder(bytes.NewReader(encoded))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&layers); err != nil {
		return nil, refusal
	}
	return layers, nil
}

// handleTenantUpdateQuotas returns a tool handler that sets quotas for a tenant.
func handleTenantUpdateQuotas(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_update_quotas", mw, id, permission.TenantsSetQuotas); refusal != nil {
			return refusal, nil
		}

		q, err := tenantQuotas(req)
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}

		info, err := svc.UpdateQuotas(ctx, id, q)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update_quotas", Err: err}
		}

		data, jsonErr := json.Marshal(tenantInfoToJSON(info))
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update_quotas", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantUpdateEntitlements defines the qrdb_tenant_update_entitlements tool schema.
func toolTenantUpdateEntitlements() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_update_entitlements",
		mcp.WithDescription("Set feature entitlements for an existing tenant: which isolation modes and dedicated-storage features the tenant's plan permits."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID to update entitlements for."),
		),
		mcp.WithString("allowed_isolation_modes",
			mcp.Description("Comma-separated list of permitted isolation modes (e.g. \"prefix,volume,raft\")."),
		),
		mcp.WithBoolean("allow_dedicated_raft",
			mcp.Description("Whether the tenant may provision dedicated Raft-backed databases."),
		),
		mcp.WithBoolean("allow_volume_storage",
			mcp.Description("Whether the tenant may provision databases on a dedicated storage volume."),
		),
		mcp.WithBoolean("allow_system_managed_barrier",
			mcp.Description("Whether the tenant may opt into the system-managed auto-unseal key-management mode for its dedicated barrier."),
		),
		mcp.WithBoolean("allow_dedicated_wal",
			mcp.Description("Whether the tenant may opt a dedicated-raft database into a per-tenant-key WAL."),
		),
		mcp.WithBoolean("allow_sqlite_vfs",
			mcp.Description("Whether the tenant may create SQLite databases in the sqlite-vfs page store (the sqlite-vfs entitlement)."),
		),
		mcp.WithString("allowed_barrier_modes",
			mcp.Description("Comma-separated dedicated-barrier sealing strategies the tenant may select (e.g. \"none,passphrase,shamir\")."),
		),
		mcp.WithObject("layers",
			mcp.Description("Entitlements of the layers above go-qrdb: an object of entitlement name to {\"granted\": true|false} or {\"names\": [...]}. A name that is left out keeps the value the tenant has."),
		),
	)
}

// handleTenantUpdateEntitlements returns a tool handler that sets entitlements
// for a tenant.
func handleTenantUpdateEntitlements(svc tenant.TenantServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_update_entitlements", mw, id, permission.TenantsSetEntitlements); refusal != nil {
			return refusal, nil
		}

		var modes []string
		if raw := mcp.ParseString(req, "allowed_isolation_modes", ""); raw != "" {
			for _, m := range strings.Split(raw, ",") {
				if trimmed := strings.TrimSpace(m); trimmed != "" {
					modes = append(modes, trimmed)
				}
			}
		}

		var barrierModes []string
		if raw := mcp.ParseString(req, "allowed_barrier_modes", ""); raw != "" {
			for _, m := range strings.Split(raw, ",") {
				if trimmed := strings.TrimSpace(m); trimmed != "" {
					barrierModes = append(barrierModes, trimmed)
				}
			}
		}

		layers, err := tenantLayerEntitlements(req)
		if err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}

		e := &quota.Entitlements{
			AllowedIsolationModes:     modes,
			AllowDedicatedRaft:        mcp.ParseBoolean(req, "allow_dedicated_raft", false),
			AllowVolumeStorage:        mcp.ParseBoolean(req, "allow_volume_storage", false),
			AllowSystemManagedBarrier: mcp.ParseBoolean(req, "allow_system_managed_barrier", false),
			AllowDedicatedWAL:         mcp.ParseBoolean(req, "allow_dedicated_wal", false),
			AllowSQLiteVFS:            mcp.ParseBoolean(req, "allow_sqlite_vfs", false),
			AllowedBarrierModes:       barrierModes,
			Layers:                    layers,
		}

		info, err := svc.UpdateEntitlements(ctx, id, e)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update_entitlements", Err: err}
		}

		data, jsonErr := json.Marshal(tenantInfoToJSON(info))
		if jsonErr != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_update_entitlements", Err: jsonErr}
		}

		return mcp.NewToolResultText(string(data)), nil
	}
}

// toolTenantSetRegistration defines the qrdb_tenant_set_registration tool
// schema.
func toolTenantSetRegistration() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_set_registration",
		mcp.WithDescription("Set a tenant's account registration mode: invite_only, open, or inherit (follow the node default auth.registration_mode). The system tenant is always invite_only."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID."),
		),
		mcp.WithString("mode",
			mcp.Required(),
			mcp.Description("invite_only, open, or inherit."),
		),
	)
}

// handleTenantSetRegistration sets a tenant's registration mode through
// the guarded tenant update (tenants:set_registration on the target).
func handleTenantSetRegistration(svc tenant.TenantServicer, reg service.RegistrationServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		mode := mcp.ParseString(req, "mode", "")
		if mode == "" {
			return mcp.NewToolResultError("mode is required"), nil
		}
		patch := tenant.TenantPatch{RegistrationMode: tenant.RegistrationMode(mode)}
		if refusal := tenantRequestRefusal("qrdb_tenant_set_registration", mw, id, func(mw *authmw.AuthMiddleware) error {
			return mw.AuthorizeTenantUpdate(ctx, id, patch)
		}); refusal != nil {
			return refusal, nil
		}
		info, err := svc.UpdateTenant(ctx, id, patch)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_set_registration", Err: err}
		}
		return registrationResult("qrdb_tenant_set_registration", info, reg)
	}
}

// toolTenantGetRegistration defines the qrdb_tenant_get_registration tool
// schema.
func toolTenantGetRegistration() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_get_registration",
		mcp.WithDescription("Read a tenant's account registration mode: its own value (invite_only, open or inherit) and the effective mode Register enforces."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID."),
		),
	)
}

// handleTenantGetRegistration reads a tenant's registration mode
// (tenants:read on the target).
func handleTenantGetRegistration(svc tenant.TenantServicer, reg service.RegistrationServicer, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, "qrdb_tenant_get_registration", mw, id, permission.TenantsRead); refusal != nil {
			return refusal, nil
		}
		info, err := svc.GetTenant(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: "qrdb_tenant_get_registration", Err: err}
		}
		return registrationResult("qrdb_tenant_get_registration", info, reg)
	}
}

// registrationResult renders info's registration setting under reg's node
// default.
func registrationResult(tool string, info *tenant.TenantInfo, reg service.RegistrationServicer) (*mcp.CallToolResult, error) {
	data, err := json.Marshal(tenant.DescribeRegistration(info, service.RegistrationNodeDefault(reg)))
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}

// tenantEnrollmentTools returns the tools that read and change a tenant's
// enrollment settings.
func tenantEnrollmentTools(svc *enrollpolicy.Service, mw *authmw.AuthMiddleware) []serverTool {
	return []serverTool{
		{Tool: toolTenantSetEnrollment(), Perm: permission.TenantsSetEnrollment, Handler: handleTenantSetEnrollment(svc, mw)},
		{Tool: toolTenantGetEnrollment(), Perm: permission.TenantsRead, Handler: handleTenantGetEnrollment(svc, mw)},
	}
}

// toolTenantSetEnrollment defines the qrdb_tenant_set_enrollment tool schema.
func toolTenantSetEnrollment() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_set_enrollment",
		mcp.WithDescription("Change a tenant's enrollment settings. Only the settings given are changed; the answer is the record as stored."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID."),
		),
		mcp.WithBoolean("ek_required",
			mcp.Description("Whether device enrollment and endorsement need a TPM endorsement key (EK)."),
		),
	)
}

// handleTenantSetEnrollment changes a tenant's enrollment settings
// (tenants:set_enrollment on the target).
func handleTenantSetEnrollment(svc *enrollpolicy.Service, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	const tool = "qrdb_tenant_set_enrollment"
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if svc == nil {
			return nil, &ToolError{Tool: tool, Err: &ServiceNotConfiguredError{Service: "tenant enrollment"}}
		}
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, tool, mw, id, permission.TenantsSetEnrollment); refusal != nil {
			return refusal, nil
		}
		// Only a JSON boolean is a value: a string or a number is refused,
		// never read as an opt-out.
		raw, given := req.GetArguments()["ek_required"]
		if !given {
			return nil, &ToolError{Tool: tool, Err: enrollpolicy.ErrNoSetting}
		}
		required, ok := raw.(bool)
		if !ok {
			return mcp.NewToolResultError("ek_required must be true or false"), nil
		}
		cur, err := svc.SetEKRequired(ctx, id, required)
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return enrollmentResult(tool, cur)
	}
}

// toolTenantGetEnrollment defines the qrdb_tenant_get_enrollment tool schema.
func toolTenantGetEnrollment() mcp.Tool {
	return mcp.NewTool("qrdb_tenant_get_enrollment",
		mcp.WithDescription("Read a tenant's enrollment settings: ek_required, true unless the tenant set it false, and whether the tenant stored it."),
		mcp.WithString("id",
			mcp.Required(),
			mcp.Description("The tenant ID."),
		),
	)
}

// handleTenantGetEnrollment reads a tenant's enrollment settings
// (tenants:read on the target).
func handleTenantGetEnrollment(svc *enrollpolicy.Service, mw *authmw.AuthMiddleware) mcpserver.ToolHandlerFunc {
	const tool = "qrdb_tenant_get_enrollment"
	return func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		if svc == nil {
			return nil, &ToolError{Tool: tool, Err: &ServiceNotConfiguredError{Service: "tenant enrollment"}}
		}
		id := mcp.ParseString(req, "id", "")
		if id == "" {
			return mcp.NewToolResultError("id is required"), nil
		}
		if refusal := tenantTargetRefusal(ctx, tool, mw, id, permission.TenantsRead); refusal != nil {
			return refusal, nil
		}
		// Another tenant's settings are a record of its IAM store, as its
		// users are: a strict tenant's are not read from outside it.
		ctx, cerr := mw.AuthorizeCrossTenantRead(ctx, id, permission.TenantsRead)
		if cerr != nil {
			return authzToolError(cerr), nil
		}
		cur, err := svc.Get(ctx, id)
		if err != nil {
			return nil, &ToolError{Tool: tool, Err: err}
		}
		return enrollmentResult(tool, cur)
	}
}

func enrollmentResult(tool string, cur enrollpolicy.Setting) (*mcp.CallToolResult, error) {
	data, err := json.Marshal(cur)
	if err != nil {
		return nil, &ToolError{Tool: tool, Err: err}
	}
	return mcp.NewToolResultText(string(data)), nil
}

// tenantTargetRefusal re-checks perm against the tenant the CALL names
// (authmw.AuthorizeTenantTarget). The tool check authorized it against the
// caller's own tenant only, which would let a tenant-local Admin read,
// change or delete any tenant. It returns the refusal to answer with, or nil
// when the call may proceed.
func tenantTargetRefusal(ctx context.Context, tool string, mw *authmw.AuthMiddleware, tenantID string, perm permission.Permission) *mcp.CallToolResult {
	return tenantRequestRefusal(tool, mw, tenantID, func(mw *authmw.AuthMiddleware) error {
		return mw.AuthorizeTenantTarget(ctx, tenantID, perm)
	})
}

// tenantRequestRefusal refuses an id that cannot name a tenant
// (tenant.ValidateTenantIDShape, classified InvalidArgument), then runs
// decide against mw and renders its refusal exactly as the tool-authorization
// middleware renders one (authzToolError). A nil middleware is the no-auth
// posture and the authorization step admits.
func tenantRequestRefusal(tool string, mw *authmw.AuthMiddleware, tenantID string, decide func(*authmw.AuthMiddleware) error) *mcp.CallToolResult {
	if err := tenant.ValidateTenantIDShape(tenantID); err != nil {
		return classifiedToolError(tool, err)
	}
	if mw == nil {
		return nil
	}
	if err := decide(mw); err != nil {
		return authzToolError(err)
	}
	return nil
}
