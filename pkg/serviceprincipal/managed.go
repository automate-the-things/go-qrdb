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

package serviceprincipal

import (
	"context"
	"slices"
	"strconv"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CreatorKind is what kind of principal a creator is.
type CreatorKind string

const (
	// CreatorUser is a user account.
	CreatorUser CreatorKind = "user"
	// CreatorService is a service principal.
	CreatorService CreatorKind = "svc"
)

// maxRoles bounds the roles bound to one record.
const maxRoles = 64

// Creator names the principal that created a managed one by what is never
// given to another: its kind, its tenant and its identifier, not its name.
type Creator struct {
	Kind     CreatorKind `json:"kind"`
	TenantID string      `json:"tenantId"`
	ID       string      `json:"id"`
}

// Management is what a managed principal's creator decided. Only the creator
// binds a role to the principal or removes one, no policy gives it anything
// its roles do not, and only the transports named accept it.
type Management struct {
	Creator    Creator  `json:"creator"`
	Transports []string `json:"transports,omitempty"`
}

// RoleAuthorizer decides whether the caller in ctx may change the roles of a
// service principal of tenantID from before to after. A bind adds roleID, an
// unbind removes it.
type RoleAuthorizer func(ctx context.Context, tenantID, roleID string, before, after []string) error

// WithManagedGate refuses a managed principal, and a role binding, with
// active's error until it returns nil: a member that does not know either
// would ignore the first and drop the second at its next write. A nil active
// leaves the store open.
func WithManagedGate(active func() error) Option {
	return func(o *options) { o.managedGate = active }
}

func (s *kvStore) managedOpen() error {
	if s.managedGate == nil {
		return nil
	}
	return s.managedGate()
}

// callerOf returns the caller of ctx as a creator, and false for a caller
// that is neither an account nor a logged-in service principal: any other has
// no identifier that a later principal cannot have.
func callerOf(ctx context.Context) (Creator, bool) {
	id := auth.IdentityFromContext(ctx)
	if id == nil {
		return Creator{}, false
	}
	if login, ok := auth.ServiceLoginOf(id); ok {
		return Creator{Kind: CreatorService, TenantID: tenantid.Normalize(login.TenantID), ID: login.PrincipalID}, login.PrincipalID != ""
	}
	if id.UserID == 0 {
		return Creator{}, false
	}
	return Creator{Kind: CreatorUser, TenantID: tenantid.Normalize(id.TenantID), ID: strconv.FormatUint(id.UserID, 10)}, true
}

// management is what req asks for, with the caller as the creator, or nil for
// a principal that is not managed.
func (s *kvStore) management(ctx context.Context, req *CreateRequest) (*Management, error) {
	if !req.Managed {
		if len(req.Transports) > 0 {
			return nil, &ValidationError{Field: "transports", Reason: "are named only for a managed service principal"}
		}
		return nil, nil
	}
	known := auth.ServiceTransports()
	for _, t := range req.Transports {
		if !slices.Contains(known, t) {
			return nil, &ValidationError{Field: "transports", Reason: strconv.Quote(t) + " is not a transport of this server"}
		}
	}
	creator, ok := callerOf(ctx)
	if !ok {
		return nil, &CreatorRequiredError{}
	}
	if err := s.managedOpen(); err != nil {
		return nil, err
	}
	transports := slices.Clone(req.Transports)
	slices.Sort(transports)
	return &Management{Creator: creator, Transports: slices.Compact(transports)}, nil
}

// refuseOthers refuses a caller that is not the creator of a managed p.
func refuseOthers(ctx context.Context, p *ServicePrincipal) error {
	if p.Management == nil {
		return nil
	}
	if caller, ok := callerOf(ctx); !ok || caller != p.Management.Creator {
		return &ManagedError{ID: p.ID}
	}
	return nil
}

func (s *kvStore) BindRole(ctx context.Context, id, roleID string, authorize RoleAuthorizer) (*ServicePrincipal, error) {
	return s.changeRoles(ctx, id, roleID, "bind role", authorize, func(roles []string) ([]string, error) {
		if slices.Contains(roles, roleID) {
			return roles, nil
		}
		if len(roles) >= maxRoles {
			return nil, &ValidationError{Field: "role_id", Reason: "at most " + strconv.Itoa(maxRoles) + " roles on one service principal"}
		}
		return append(slices.Clone(roles), roleID), nil
	})
}

func (s *kvStore) UnbindRole(ctx context.Context, id, roleID string, authorize RoleAuthorizer) (*ServicePrincipal, error) {
	return s.changeRoles(ctx, id, roleID, "unbind role", authorize, func(roles []string) ([]string, error) {
		i := slices.Index(roles, roleID)
		if i < 0 {
			return nil, &RoleNotBoundError{RoleID: roleID, PrincipalID: id}
		}
		return slices.Delete(slices.Clone(roles), i, i+1), nil
	})
}

// changeRoles replaces the roles of id with what edit makes of them. Every
// check is made on the record that is swapped, the creator's first.
func (s *kvStore) changeRoles(ctx context.Context, id, roleID, op string, authorize RoleAuthorizer, edit func([]string) ([]string, error)) (*ServicePrincipal, error) {
	tenantID, kv, err := s.open(ctx, "", op)
	if err != nil {
		return nil, err
	}
	if uuid.Validate(roleID) != nil {
		return nil, &ValidationError{Field: "role_id", Reason: "must be a role identifier"}
	}
	if authorize == nil {
		return nil, ErrNoRoleAuthorizer
	}
	if err := s.managedOpen(); err != nil {
		return nil, err
	}
	return change(ctx, kv, tenantID, id, op, func(p *ServicePrincipal) error {
		if err := refuseOthers(ctx, p); err != nil {
			return err
		}
		after, err := edit(p.RoleIDs)
		if err != nil {
			return err
		}
		if err := authorize(ctx, tenantID, roleID, slices.Clone(p.RoleIDs), slices.Clone(after)); err != nil {
			return err
		}
		p.RoleIDs = after
		return nil
	})
}
