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

package main

import (
	"context"
	"errors"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// RoleBinding exposes role management operations to the Wails frontend.
type RoleBinding struct {
	logger *sdk.ConcreteLogger
	conn   *ConnectionBinding
}

// NewRoleBinding creates a new RoleBinding backed by the given connection.
func NewRoleBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding) *RoleBinding {
	return &RoleBinding{logger: log, conn: conn}
}

// Create creates a new role with a generated UUID.
func (b *RoleBinding) Create(req *transport.CreateRoleRequest) (*transport.Role, error) {
	b.logger.Debug("Create called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	role, err := cl.Roles().CreateRole(context.Background(), req)
	if err != nil {
		b.logger.Error("Create failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Create completed", "roleID", role.ID)
	return role, nil
}

// Get retrieves a role by its globally unique ID.
func (b *RoleBinding) Get(id string) (*transport.Role, error) {
	b.logger.Debug("Get called", "id", id)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Get failed", "error", err)
		return nil, err
	}
	role, err := cl.Roles().GetRole(context.Background(), id)
	if err != nil {
		b.logger.Error("Get failed", "id", id, "error", err)
		return nil, err
	}
	b.logger.Debug("Get completed", "id", id)
	return role, nil
}

// Update applies partial updates to an existing role.
func (b *RoleBinding) Update(req *transport.UpdateRoleRequest) (*transport.Role, error) {
	b.logger.Debug("Update called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	role, err := cl.Roles().UpdateRole(context.Background(), req)
	if err != nil {
		b.logger.Error("Update failed", "error", err)
		return nil, err
	}
	b.logger.Debug("Update completed")
	return role, nil
}

// Delete removes a non-system role by ID.
func (b *RoleBinding) Delete(id string) error {
	b.logger.Debug("Delete called", "id", id)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Delete failed", "error", err)
		return err
	}
	if err := cl.Roles().DeleteRole(context.Background(), id); err != nil {
		b.logger.Error("Delete failed", "id", id, "error", err)
		return err
	}
	b.logger.Debug("Delete completed", "id", id)
	return nil
}

// List returns a paginated list of roles for the given tenant.
func (b *RoleBinding) List(req *transport.ListRolesRequest) (*transport.ListRolesResponse, error) {
	b.logger.Debug("List called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	resp, err := cl.Roles().ListRoles(context.Background(), req)
	if err != nil {
		b.logger.Error("List failed", "error", err)
		return nil, err
	}
	b.logger.Debug("List completed")
	return resp, nil
}

// Assign assigns a role to a user.
func (b *RoleBinding) Assign(userID, roleID string) error {
	b.logger.Debug("Assign called", "userID", userID, "roleID", roleID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Assign failed", "error", err)
		return err
	}
	uid, err := parseUserID(userID)
	if err != nil {
		b.logger.Error("Assign failed", "error", err)
		return err
	}
	if err := cl.Roles().AssignRole(context.Background(), uid, roleID); err != nil {
		b.logger.Error("Assign failed", "error", err)
		return err
	}
	b.logger.Debug("Assign completed")
	return nil
}

// Unassign removes a role assignment from a user.
func (b *RoleBinding) Unassign(userID, roleID string) error {
	b.logger.Debug("Unassign called", "userID", userID, "roleID", roleID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Unassign failed", "error", err)
		return err
	}
	uid, err := parseUserID(userID)
	if err != nil {
		b.logger.Error("Unassign failed", "error", err)
		return err
	}
	if err := cl.Roles().UnassignRole(context.Background(), uid, roleID); err != nil {
		b.logger.Error("Unassign failed", "error", err)
		return err
	}
	b.logger.Debug("Unassign completed")
	return nil
}

// ListPermissions returns all available permission categories for UI rendering.
func (b *RoleBinding) ListPermissions() (*transport.ListPermissionsResponse, error) {
	b.logger.Debug("ListPermissions called")
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("ListPermissions failed", "error", err)
		return nil, err
	}
	resp, err := cl.Roles().ListPermissions(context.Background())
	if err != nil {
		b.logger.Error("ListPermissions failed", "error", err)
		return nil, err
	}
	b.logger.Debug("ListPermissions completed")
	return resp, nil
}

// Reconcile converges the built-in roles of tenantID onto this server
// build's definitions and reports what changed. An empty tenantID is the
// caller's own tenant, as POST /roles/reconcile treats an omitted tenant_id.
func (b *RoleBinding) Reconcile(tenantID string) (*transport.ReconcileRolesResponse, error) {
	b.logger.Debug("Reconcile called", "tenant", tenantID)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Reconcile failed", "error", err)
		return nil, err
	}
	resp, err := cl.Roles().ReconcileBuiltInRoles(context.Background(), &transport.ReconcileRolesRequest{TenantID: tenantID})
	if err != nil {
		b.logger.Error("Reconcile failed", "tenant", tenantID, "error", err)
		return nil, err
	}
	b.logger.Debug("Reconcile completed", "tenant", resp.TenantID, "changed", len(resp.Roles))
	return resp, nil
}

// AuthorizeInput is the desktop form of an authorize request: the identity
// whose access to (resource, action) is evaluated.
type AuthorizeInput struct {
	Resource string              `json:"resource"`
	Action   string              `json:"action"`
	Identity *transport.Identity `json:"identity,omitempty"`
}

// AuthorizeDecision is the outcome of Authorize: Allowed, or the denial's
// reason.
type AuthorizeDecision struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason"`
}

// Authorize evaluates whether req.Identity may perform req.Action on
// req.Resource. A typed denial is a decision (Allowed false, its message as
// Reason); any other failure is returned as an error. The Go SDK's
// RBAC().Authorize evaluates a named identity only, so the desktop needs
// req.Identity: an omitted identity is refused rather than guessed.
func (b *RoleBinding) Authorize(req AuthorizeInput) (*AuthorizeDecision, error) {
	b.logger.Debug("Authorize called", "resource", req.Resource, "action", req.Action)
	cl, err := b.conn.loadClient()
	if err != nil {
		b.logger.Error("Authorize failed", "error", err)
		return nil, err
	}
	if req.Identity == nil {
		err := &InvalidInputError{Field: "identity", Reason: "is required on the desktop: the Go SDK evaluates a named identity"}
		b.logger.Error("Authorize failed", "error", err)
		return nil, err
	}
	err = cl.RBAC().Authorize(context.Background(), req.Identity, req.Resource, req.Action)
	if err == nil {
		b.logger.Debug("Authorize completed", "allowed", true)
		return &AuthorizeDecision{Allowed: true}, nil
	}
	var denied *transport.AuthorizationDeniedError
	if errors.As(err, &denied) || errors.Is(err, sdk.ErrPermissionDenied) {
		// A remote transport reports a denial as AuthorizationDeniedError;
		// the embedded one returns the authorizer's denial, which matches
		// ErrPermissionDenied (a *PermissionDeniedError wraps it).
		b.logger.Debug("Authorize completed", "allowed", false)
		return &AuthorizeDecision{Allowed: false, Reason: err.Error()}, nil
	}
	b.logger.Error("Authorize failed", "error", err)
	return nil, err
}
