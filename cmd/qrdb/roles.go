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

package main

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newRolesCmd creates the "roles" command group with all role management
// subcommands: list, create, get, update, delete, assign, unassign, and permissions.
func newRolesCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "roles",
		Short: "Role management",
		Long:  "Create, update, delete, assign, unassign, and list RBAC roles and permissions.",
	}

	cmd.AddCommand(
		newRolesListCmd(),
		newRolesCreateCmd(),
		newRolesGetCmd(),
		newRolesGetByNameCmd(),
		newRolesUpdateCmd(),
		newRolesDeleteCmd(),
		newRolesAssignCmd(),
		newRolesUnassignCmd(),
		newRolesPermissionsCmd(),
		newRolesResolvePermissionsCmd(),
		newRolesOwnPermissionsCmd(),
		newRolesReconcileCmd(),
	)

	return cmd
}

// newRolesListCmd creates the "roles list" subcommand.
func newRolesListCmd() *cobra.Command {
	var (
		tenantID string
		page     int
		pageSize int
	)

	cmd := &cobra.Command{
		Use:   "list",
		Short: "List roles",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req := &transport.ListRolesRequest{
				TenantID: tenantID,
				Page:     page,
				PageSize: pageSize,
			}

			resp, err := client.Roles().ListRoles(cmd.Context(), req)
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				headers := []string{"ID", "NAME", "TENANT_ID", "PERMISSIONS", "SYSTEM", "CREATED_AT"}
				var rows [][]string
				for _, r := range resp.Roles {
					rows = append(rows, roleRow(r))
				}
				printTable(headers, rows)
				if resp.HasMore {
					_, _ = fmt.Fprintf(outputWriter, "\nTotal: %d (more results available)\n", resp.Total)
				}
				return nil
			}
		},
	}

	cmd.Flags().StringVar(&tenantID, "tenant-id", "", "Filter by tenant ID")
	cmd.Flags().IntVar(&page, "page", 0, "Page number for pagination")
	cmd.Flags().IntVar(&pageSize, "page-size", 0, "Number of results per page")

	return cmd
}

// roleFieldFlags holds the values of the flags that set a role's descriptive
// fields, which "roles create" and "roles update" share.
type roleFieldFlags struct {
	displayName string
	description string
	attributes  []string
	metadata    []string
}

// roleFieldFlags' flag names.
const (
	roleDisplayNameFlag = "display-name"
	roleDescriptionFlag = "description"
	roleAttributeFlag   = "attribute"
	roleMetadataFlag    = "metadata"
)

// register adds the flags to cmd. emptyNote says in each flag's help what an
// empty value does.
func (f *roleFieldFlags) register(cmd *cobra.Command, emptyNote string) {
	cmd.Flags().StringVar(&f.displayName, roleDisplayNameFlag, "", "Name shown to people"+emptyNote)
	cmd.Flags().StringVar(&f.description, roleDescriptionFlag, "", "What the role is for"+emptyNote)
	cmd.Flags().StringArrayVar(&f.attributes, roleAttributeFlag, nil, "Attribute key=value; repeatable, sets the whole map"+emptyNote)
	cmd.Flags().StringArrayVar(&f.metadata, roleMetadataFlag, nil, "Metadata entry key=value; repeatable, sets the whole map"+emptyNote)
}

// maps returns the attributes and the metadata cmd was given: nil for a flag
// that was not given, and a non-nil empty map for one given as "".
func (f *roleFieldFlags) maps(cmd *cobra.Command) (attributes, metadata map[string]string, err error) {
	if cmd.Flags().Changed(roleAttributeFlag) {
		if attributes, err = parseRoleMap(roleAttributeFlag, f.attributes); err != nil {
			return nil, nil, err
		}
	}
	if cmd.Flags().Changed(roleMetadataFlag) {
		if metadata, err = parseRoleMap(roleMetadataFlag, f.metadata); err != nil {
			return nil, nil, err
		}
	}
	return attributes, metadata, nil
}

// parseRoleMap turns the key=value entries of flag into a map. One empty entry
// alone is the empty map; anywhere else it is refused, as every other entry
// that names no key is.
func parseRoleMap(flag string, entries []string) (map[string]string, error) {
	out := make(map[string]string, len(entries))
	if len(entries) == 1 && entries[0] == "" {
		return out, nil
	}
	for _, e := range entries {
		k, v, ok := strings.Cut(e, "=")
		if !ok || k == "" {
			return nil, &InvalidFlagValueError{Flag: flag, Value: e, Want: "key=value"}
		}
		out[k] = v
	}
	return out, nil
}

// newRolesCreateCmd creates the "roles create" subcommand.
func newRolesCreateCmd() *cobra.Command {
	var (
		name        string
		tenantID    string
		permissions string
		fields      roleFieldFlags
	)

	cmd := &cobra.Command{
		Use:   "create",
		Short: "Create a new role",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			attributes, metadata, err := fields.maps(cmd)
			if err != nil {
				return err
			}
			req := &transport.CreateRoleRequest{
				Name:        name,
				TenantID:    tenantID,
				Attributes:  attributes,
				DisplayName: fields.displayName,
				Description: fields.description,
				Metadata:    metadata,
			}

			if permissions != "" {
				req.Permissions = splitAndTrim(permissions)
			}

			role, err := client.Roles().CreateRole(cmd.Context(), req)
			if err != nil {
				return err
			}

			return printRole(role)
		},
	}

	cmd.Flags().StringVar(&name, "name", "", "Role name")
	_ = cmd.MarkFlagRequired("name")
	cmd.Flags().StringVar(&permissions, "permissions", "", "Comma-separated permissions")
	_ = cmd.MarkFlagRequired("permissions")
	cmd.Flags().StringVar(&tenantID, "tenant-id", "", "Tenant ID")
	fields.register(cmd, "")

	return cmd
}

// newRolesGetCmd creates the "roles get" subcommand.
func newRolesGetCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "get <id>",
		Short: "Retrieve a role by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id := args[0]

			role, err := client.Roles().GetRole(cmd.Context(), id)
			if err != nil {
				return err
			}

			return printRole(role)
		},
	}
}

// newRolesGetByNameCmd creates the "roles get-by-name" subcommand.
func newRolesGetByNameCmd() *cobra.Command {
	var tenantID string

	cmd := &cobra.Command{
		Use:   "get-by-name <name>",
		Short: "Retrieve a role by its tenant-scoped name",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			role, err := client.Roles().GetRoleByName(cmd.Context(), &transport.GetRoleByNameRequest{
				TenantID: tenantID,
				Name:     args[0],
			})
			if err != nil {
				return err
			}

			return printRole(role)
		},
	}

	cmd.Flags().StringVar(&tenantID, "tenant-id", "", "Tenant ID (defaults to the system tenant)")

	return cmd
}

// newRolesUpdateCmd creates the "roles update" subcommand.
func newRolesUpdateCmd() *cobra.Command {
	var (
		name        string
		permissions string
		fields      roleFieldFlags
	)

	cmd := &cobra.Command{
		Use:   "update <id>",
		Short: "Update an existing role",
		Long: "Update an existing role.\n\n" +
			"A flag that is not given leaves its field as it is. --display-name,\n" +
			"--description, --attribute and --metadata clear their field when given as\n" +
			"\"\"; --attribute and --metadata otherwise replace the whole map.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			attributes, metadata, err := fields.maps(cmd)
			if err != nil {
				return err
			}
			req := &transport.UpdateRoleRequest{
				ID:         args[0],
				Name:       name,
				Attributes: attributes,
				Metadata:   metadata,
			}
			if cmd.Flags().Changed(roleDisplayNameFlag) {
				req.DisplayName = &fields.displayName
			}
			if cmd.Flags().Changed(roleDescriptionFlag) {
				req.Description = &fields.description
			}

			if permissions != "" {
				req.Permissions = splitAndTrim(permissions)
			}

			role, err := client.Roles().UpdateRole(cmd.Context(), req)
			if err != nil {
				return err
			}

			return printRole(role)
		},
	}

	cmd.Flags().StringVar(&name, "name", "", "New role name")
	cmd.Flags().StringVar(&permissions, "permissions", "", "Comma-separated permissions")
	fields.register(cmd, " (\"\" clears it)")

	return cmd
}

// newRolesDeleteCmd creates the "roles delete" subcommand.
func newRolesDeleteCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "delete <id>",
		Short: "Delete a role by ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			id := args[0]

			if err := client.Roles().DeleteRole(cmd.Context(), id); err != nil {
				return err
			}

			printOK()
			return nil
		},
	}
}

// newRolesAssignCmd creates the "roles assign" subcommand.
func newRolesAssignCmd() *cobra.Command {
	var (
		userID string
		roleID string
	)

	cmd := &cobra.Command{
		Use:   "assign",
		Short: "Assign a role to a user",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			uid, err := parseUserID(userID)
			if err != nil {
				return err
			}
			if err := client.Roles().AssignRole(cmd.Context(), uid, roleID); err != nil {
				return err
			}

			printOK()
			return nil
		},
	}

	cmd.Flags().StringVar(&userID, "user", "", "User ID")
	_ = cmd.MarkFlagRequired("user")
	cmd.Flags().StringVar(&roleID, "role", "", "Role ID")
	_ = cmd.MarkFlagRequired("role")

	return cmd
}

// newRolesUnassignCmd creates the "roles unassign" subcommand.
func newRolesUnassignCmd() *cobra.Command {
	var (
		userID string
		roleID string
	)

	cmd := &cobra.Command{
		Use:   "unassign",
		Short: "Remove a role from a user",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			uid, err := parseUserID(userID)
			if err != nil {
				return err
			}
			if err := client.Roles().UnassignRole(cmd.Context(), uid, roleID); err != nil {
				return err
			}

			printOK()
			return nil
		},
	}

	cmd.Flags().StringVar(&userID, "user", "", "User ID")
	_ = cmd.MarkFlagRequired("user")
	cmd.Flags().StringVar(&roleID, "role", "", "Role ID")
	_ = cmd.MarkFlagRequired("role")

	return cmd
}

// newRolesPermissionsCmd creates the "roles permissions" subcommand.
func newRolesPermissionsCmd() *cobra.Command {
	var detail bool
	cmd := &cobra.Command{
		Use:   "permissions",
		Short: "List all available permissions",
		Long: "List every registered permission grouped by category. With --detail, list each " +
			"permission's name, resource, action and declared tenancy scope from the server's " +
			"permission catalog (permissions:list).",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if detail {
				return runRolesPermissionsDetail(cmd)
			}
			resp, err := client.Roles().ListPermissions(cmd.Context())
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				for _, cat := range resp.Categories {
					_, _ = fmt.Fprintf(outputWriter, "%s (%s):\n", cat.Name, cat.Group)
					for _, perm := range cat.Permissions {
						_, _ = fmt.Fprintf(outputWriter, "  - %s\n", perm)
					}
				}
				return nil
			}
		},
	}
	cmd.Flags().BoolVar(&detail, "detail", false, "List name, resource, action and scope of every permission")
	return cmd
}

// PermissionClientUnavailableError reports a client with no PermissionClient
// (a closed client).
type PermissionClientUnavailableError struct{}

// Error returns a human-readable description.
func (e *PermissionClientUnavailableError) Error() string {
	return "permission client unavailable: the client is closed"
}

// runRolesPermissionsDetail prints the permission catalog through
// client.Permissions().List: name, resource, action and scope.
func runRolesPermissionsDetail(cmd *cobra.Command) error {
	pc := client.Permissions()
	if pc == nil {
		return &PermissionClientUnavailableError{}
	}
	perms, err := pc.List(cmd.Context())
	if err != nil {
		return err
	}
	switch outputFormat {
	case "json":
		return printJSON(ownPermissionsOutput{Permissions: perms})
	case "yaml":
		return printYAML(ownPermissionsOutput{Permissions: perms})
	default:
		rows := make([][]string, len(perms))
		for i, p := range perms {
			rows[i] = []string{p.Name, p.Resource, p.Action, string(p.Scope)}
		}
		printTable([]string{"NAME", "RESOURCE", "ACTION", "SCOPE"}, rows)
		return nil
	}
}

// newRolesResolvePermissionsCmd creates the "roles resolve-permissions"
// subcommand, which reports the union of effective permissions for the
// given role IDs.
func newRolesResolvePermissionsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "resolve-permissions <role-id> [role-id...]",
		Short: "Resolve the effective permissions for a set of roles",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			resp, err := client.Roles().ResolvePermissions(cmd.Context(), &transport.ResolvePermissionsRequest{
				RoleIDs: args,
			})
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				for _, perm := range resp.Permissions {
					_, _ = fmt.Fprintf(outputWriter, "%s\n", perm)
				}
				return nil
			}
		},
	}
}

// ownPermissionsOutput is the json/yaml shape of roles own-permissions,
// the same document the server's own-permissions endpoint returns.
type ownPermissionsOutput struct {
	Permissions []transport.PermissionInfo `json:"permissions" yaml:"permissions"`
}

func newRolesOwnPermissionsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "own-permissions",
		Short: "List the authenticated caller's own effective permissions",
		Long: "List the concrete permissions the authenticated caller holds, with wildcard grants " +
			"expanded and each permission's tenancy scope. The server answers for the caller " +
			"only, so no permission beyond authentication is needed.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			rc := client.RBAC()
			if rc == nil {
				return &RBACClientUnavailableError{}
			}
			perms, err := rc.ListOwnPermissions(cmd.Context())
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(ownPermissionsOutput{Permissions: perms})
			case "yaml":
				return printYAML(ownPermissionsOutput{Permissions: perms})
			default:
				rows := make([][]string, len(perms))
				for i, p := range perms {
					rows[i] = []string{p.Name, p.Resource, p.Action, string(p.Scope)}
				}
				printTable([]string{"NAME", "RESOURCE", "ACTION", "SCOPE"}, rows)
				return nil
			}
		},
	}
}

// RBACClientUnavailableError is returned when the active connection does
// not expose an RBAC client (its transport does not implement
// transport.RBACProvider).
type RBACClientUnavailableError struct{}

// Error returns a human-readable description.
func (e *RBACClientUnavailableError) Error() string {
	return "qrdb: roles: no RBAC client available on the active connection"
}

// RoleReconcileFailuresError is returned by `qrdb roles reconcile
// --all-tenants` when one or more tenants failed to reconcile. Every other
// tenant was still reconciled; re-running retries the failed ones.
type RoleReconcileFailuresError struct {
	Failed []transport.RoleReconcileFailedTenant
}

// Error names every failed tenant.
func (e *RoleReconcileFailuresError) Error() string {
	ids := make([]string, len(e.Failed))
	for i, f := range e.Failed {
		ids[i] = f.TenantID
	}
	return "qrdb: roles: built-in role reconcile failed for tenant(s) " + strings.Join(ids, ", ")
}

// newRolesReconcileCmd creates the "roles reconcile" subcommand, which
// converges a tenant's stored built-in roles onto the server build's
// definitions. It is the only way to repair a tenant seeded before a
// permission was renamed or added: built-in roles are otherwise immutable.
func newRolesReconcileCmd() *cobra.Command {
	var (
		tenantID   string
		allTenants bool
	)

	cmd := &cobra.Command{
		Use:   "reconcile",
		Short: "Converge a tenant's built-in roles onto the server build's definitions",
		Long: "Converge a tenant's built-in roles onto the server build's definitions.\n\n" +
			"With --all-tenants, converge every tenant's built-in roles in one pass: a\n" +
			"platform operator verb (roles:reconcile_all). Sealed and refused tenants\n" +
			"are reported as skipped; a tenant that fails is reported and the command\n" +
			"exits non-zero after the rest have been reconciled.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if allTenants {
				return runRolesReconcileAllTenants(cmd)
			}
			resp, err := client.Roles().ReconcileBuiltInRoles(cmd.Context(), &transport.ReconcileRolesRequest{
				TenantID: tenantID,
			})
			if err != nil {
				return err
			}

			switch outputFormat {
			case "json":
				return printJSON(resp)
			case "yaml":
				return printYAML(resp)
			default:
				printRoleReconcileReport(resp)
				return nil
			}
		},
	}

	cmd.Flags().StringVar(&tenantID, "tenant", "", "Tenant ID (defaults to the caller's own tenant)")
	cmd.Flags().BoolVar(&allTenants, "all-tenants", false, "Reconcile every tenant's built-in roles (platform operator, roles:reconcile_all)")
	cmd.MarkFlagsMutuallyExclusive("tenant", "all-tenants")

	return cmd
}

// runRolesReconcileAllTenants runs `qrdb roles reconcile --all-tenants`. It
// prints the whole report, then fails with *RoleReconcileFailuresError when
// any tenant failed, so a script sees a non-zero exit only after every other
// tenant has been reconciled.
func runRolesReconcileAllTenants(cmd *cobra.Command) error {
	resp, err := client.Roles().ReconcileBuiltInRolesAllTenants(cmd.Context())
	if err != nil {
		return err
	}

	switch outputFormat {
	case "json":
		err = printJSON(resp)
	case "yaml":
		err = printYAML(resp)
	default:
		for i := range resp.Tenants {
			printRoleReconcileReport(&resp.Tenants[i])
		}
		for _, s := range resp.Skipped {
			_, _ = fmt.Fprintf(outputWriter, "Tenant %s: skipped (%s)", s.TenantID, s.Reason)
			if s.Detail != "" {
				_, _ = fmt.Fprintf(outputWriter, ": %s", s.Detail)
			}
			_, _ = fmt.Fprintln(outputWriter)
		}
		for _, f := range resp.Failed {
			_, _ = fmt.Fprintf(outputWriter, "Tenant %s: FAILED: %s\n", f.TenantID, f.Error)
		}
	}
	if err != nil {
		return err
	}
	if len(resp.Failed) > 0 {
		return &RoleReconcileFailuresError{Failed: resp.Failed}
	}
	return nil
}

// printRoleReconcileReport writes one tenant's reconcile report as text.
func printRoleReconcileReport(resp *transport.ReconcileRolesResponse) {
	if len(resp.Roles) == 0 {
		_, _ = fmt.Fprintf(outputWriter, "Tenant %s: built-in roles already current\n", resp.TenantID)
		return
	}
	_, _ = fmt.Fprintf(outputWriter, "Tenant %s:\n", resp.TenantID)
	for _, r := range resp.Roles {
		verb := "updated"
		if r.Created {
			verb = "created"
		}
		_, _ = fmt.Fprintf(outputWriter, "  %s (%s) %s\n", r.Name, r.RoleID, verb)
		for _, p := range r.Added {
			_, _ = fmt.Fprintf(outputWriter, "    + %s\n", p)
		}
		for _, p := range r.Removed {
			_, _ = fmt.Fprintf(outputWriter, "    - %s\n", p)
		}
	}
}

// printRole prints a single Role in the current output format.
func printRole(r *transport.Role) error {
	switch outputFormat {
	case "json":
		return printJSON(r)
	case "yaml":
		return printYAML(r)
	default:
		_, _ = fmt.Fprintf(outputWriter, "ID:          %s\n", r.ID)
		_, _ = fmt.Fprintf(outputWriter, "Name:        %s\n", r.Name)
		_, _ = fmt.Fprintf(outputWriter, "TenantID:    %s\n", r.TenantID)
		_, _ = fmt.Fprintf(outputWriter, "Permissions: %s\n", strings.Join(r.Permissions, ", "))
		_, _ = fmt.Fprintf(outputWriter, "System:      %s\n", strconv.FormatBool(r.System))
		_, _ = fmt.Fprintf(outputWriter, "CreatedAt:   %s\n", r.CreatedAt)
		_, _ = fmt.Fprintf(outputWriter, "UpdatedAt:   %s\n", r.UpdatedAt)
		printRoleFields(r)
		if len(r.RetiredPermissions) > 0 {
			// Drift, not an error: the role carries verbs this server build no
			// longer defines. `qrdb roles reconcile` is the repair.
			_, _ = fmt.Fprintf(outputWriter, "Retired:     %s\n", strings.Join(r.RetiredPermissions, ", "))
		}
		return nil
	}
}

// printRoleFields writes the descriptive fields r carries, one line each. The
// values are free text another administrator wrote, so they are quoted: a
// space, a comma or a terminal control character in one shows as itself.
func printRoleFields(r *transport.Role) {
	if r.DisplayName != "" {
		_, _ = fmt.Fprintf(outputWriter, "DisplayName: %q\n", r.DisplayName)
	}
	if r.Description != "" {
		_, _ = fmt.Fprintf(outputWriter, "Description: %q\n", r.Description)
	}
	if len(r.Attributes) > 0 {
		_, _ = fmt.Fprintf(outputWriter, "Attributes:  %s\n", formatRoleMap(r.Attributes))
	}
	if len(r.Metadata) > 0 {
		_, _ = fmt.Fprintf(outputWriter, "Metadata:    %s\n", formatRoleMap(r.Metadata))
	}
}

// formatRoleMap renders m as quoted key=value entries in key order.
func formatRoleMap(m map[string]string) string {
	entries := make([]string, 0, len(m))
	for _, k := range slices.Sorted(maps.Keys(m)) {
		entries = append(entries, strconv.Quote(k)+"="+strconv.Quote(m[k]))
	}
	return strings.Join(entries, ", ")
}

// roleRow converts a Role into a table row for tabular output.
func roleRow(r *transport.Role) []string {
	return []string{
		r.ID,
		r.Name,
		r.TenantID,
		strings.Join(r.Permissions, ","),
		strconv.FormatBool(r.System),
		r.CreatedAt,
	}
}
