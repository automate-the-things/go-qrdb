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

package lifecyclerequest

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	// SourceTenant is the built-in source a tenant asks as about itself.
	SourceTenant = "tenant"
	// SourceManual is the built-in source a person asks as. It is off until
	// Registry.SetManual switches it on.
	SourceManual = "manual"
	// KindTenant is the kind of target that is a tenant, named by its id.
	KindTenant = "tenant"
)

// manualPermission is what a person holds to act as SourceManual.
const manualPermission permission.Permission = "lifecycle:request:cross"

// pluginPrincipalPrefix begins the name of every plugin's service principal.
const pluginPrincipalPrefix = "ext."

// maxNameLen bounds the name of a kind, a source and a service principal.
const maxNameLen = 64

var (
	// registeredName is the form of a kind's and a source's name, the form
	// internal/holds asks of both.
	registeredName = regexp.MustCompile(`^[a-z]([a-z0-9._-]*[a-z0-9])?$`)
	// principalName is the form of a service principal's name. It has no upper
	// case, so a plugin's prefix has one spelling.
	principalName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)
)

// Action is what a source asks for.
type Action string

const (
	// ActionSuspend places the source's hold on the target.
	ActionSuspend Action = "suspend"
	// ActionResume lifts the source's hold.
	ActionResume Action = "resume"
	// ActionDelete records the source's request to delete the target.
	ActionDelete Action = "delete"
	// ActionKeep withdraws the source's request to delete.
	ActionKeep Action = "keep"
)

// allActions returns the fixed list of actions.
func allActions() []Action {
	return []Action{ActionSuspend, ActionResume, ActionDelete, ActionKeep}
}

// Grant is one pair a source may ask: an action on a kind of target.
type Grant struct {
	Action Action
	Kind   string
}

// Limit is how many targets a source may name in how much time. The zero Limit
// is no limit.
type Limit struct {
	Targets int
	Window  time.Duration
}

// Source is a system that may ask for lifecycle actions, and what it may ask.
// Its grant is the right to ask, not the right to act.
type Source struct {
	// Name identifies the source: 1 to 64 lower-case letters, digits, dots,
	// underscores and hyphens, starting with a letter and ending with a letter
	// or digit.
	Name string
	// Principal names the one service principal, in the system tenant, that
	// may act as the source. A name that starts with "ext." is a plugin's.
	Principal string
	// Grants are the actions the source may ask, each on a registered kind of
	// target.
	Grants []Grant
	// Reasons are those the source may give.
	Reasons []Reason
	// Limit bounds the targets the source may name. A plugin's source must
	// have one. The registry keeps it and counts nothing.
	Limit Limit
}

// Request is one request of a source for an action on a target.
type Request struct {
	Source string
	Kind   string
	Target string
	Action Action
	Reason Reason
}

// builtInSources returns the sources every registry knows. Who may act as each
// is its own rule in mayAct, so neither names a service principal.
func builtInSources() map[string]Source {
	grants := make([]Grant, 0, len(allActions()))
	for _, action := range allActions() {
		grants = append(grants, Grant{Action: action, Kind: KindTenant})
	}
	return map[string]Source{
		SourceTenant: {Name: SourceTenant, Grants: grants, Reasons: []Reason{ReasonOwnerRequest}},
		SourceManual: {Name: SourceManual, Grants: grants, Reasons: allReasons()},
	}
}

// clone returns a copy that shares no memory with s.
func (s Source) clone() Source {
	s.Grants = slices.Clone(s.Grants)
	s.Reasons = slices.Clone(s.Reasons)
	return s
}

// validate refuses a source that is malformed, has the name of a built-in one,
// could ask nothing, names a kind outside kinds, or is a plugin's and has no
// limit.
func (s Source) validate(kinds map[string]struct{}) error {
	if !validName(registeredName, s.Name) {
		return &MalformedNameError{Role: RoleSource, Name: s.Name}
	}
	if s.Name == SourceTenant || s.Name == SourceManual {
		return &BuiltInSourceError{Source: s.Name}
	}
	if !validName(principalName, s.Principal) {
		return &MalformedNameError{Role: RolePrincipal, Name: s.Principal}
	}
	if len(s.Grants) == 0 {
		return &EmptyGrantError{Source: s.Name, Role: RoleAction}
	}
	for _, grant := range s.Grants {
		if !slices.Contains(allActions(), grant.Action) {
			return &UnknownError{Role: RoleAction, Name: string(grant.Action)}
		}
		if _, ok := kinds[grant.Kind]; !ok {
			return &UnknownError{Role: RoleKind, Name: grant.Kind}
		}
	}
	if len(s.Reasons) == 0 {
		return &EmptyGrantError{Source: s.Name, Role: RoleReason}
	}
	for _, reason := range s.Reasons {
		if !slices.Contains(allReasons(), reason) {
			return &UnknownError{Role: RoleReason, Name: string(reason)}
		}
	}
	if s.Limit == (Limit{}) {
		if strings.HasPrefix(s.Principal, pluginPrincipalPrefix) {
			return &LimitRequiredError{Source: s.Name}
		}
		return nil
	}
	if s.Limit.Targets <= 0 || s.Limit.Window <= 0 {
		return &InvalidLimitError{Source: s.Name, Limit: s.Limit}
	}
	return nil
}

// mayAct returns nil when id may act as the source on target, and the reason
// when it may not.
func (s Source) mayAct(ctx context.Context, authorizer auth.Authorizer, id *auth.Identity, target string) error {
	if id == nil {
		return errNoIdentity
	}
	if _, delegated := auth.DelegationOf(id); delegated {
		return errDelegated
	}
	switch s.Name {
	case SourceTenant:
		if !id.TenantOwner || id.TenantID == "" || id.TenantID != target {
			return errNotTenantAdmin
		}
		return nil
	case SourceManual:
		// Only an identity bound to a user account is a person: a service
		// principal and a client's token carry no user id.
		if id.UserID == 0 || id.TenantID != tenantid.System {
			return errNotSystemUser
		}
		return authorizer.Authorize(ctx, id, permission.Resource(manualPermission), permission.Action(manualPermission))
	default:
		// The name is matched in the form only the process itself can make: no
		// transport accepts an identity that carries it.
		if id.TenantID != tenantid.System ||
			id.Subject != auth.ServicePrincipalSubjectPrefix+s.Principal ||
			id.Metadata[auth.ServicePrincipalMetadataKey] != s.Principal {
			return errOtherPrincipal
		}
		return nil
	}
}

// validName reports whether name has the form and a permitted length.
func validName(form *regexp.Regexp, name string) bool {
	return len(name) <= maxNameLen && form.MatchString(name)
}
