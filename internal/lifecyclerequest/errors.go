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
	"errors"
	"fmt"
)

// The reasons a source's rule gives, each wrapped in a *NotSourceError.
var (
	errNoIdentity     = errors.New("no authenticated identity")
	errDelegated      = errors.New("a delegated identity may not ask")
	errOtherPrincipal = errors.New("not the source's service principal")
	errNotTenantAdmin = errors.New("not the target tenant's own Admin")
	errNotSystemUser  = errors.New("not a user of the system tenant")
)

// NameRole says what the name in an error names.
type NameRole string

const (
	// RoleKind is a kind of target.
	RoleKind NameRole = "kind"
	// RoleSource is a source.
	RoleSource NameRole = "source"
	// RolePrincipal is the service principal that acts as a source.
	RolePrincipal NameRole = "principal"
	// RoleAction is an action.
	RoleAction NameRole = "action"
	// RoleReason is a reason.
	RoleReason NameRole = "reason"
)

// AuthorizerRequiredError reports a registry built without the authorizer that
// decides who may act as the source manual.
type AuthorizerRequiredError struct{}

// Error says what is missing.
func (e *AuthorizerRequiredError) Error() string {
	return "lifecycle request: the authorizer is required"
}

// MalformedNameError refuses to register a name that does not have the form
// its role asks for.
type MalformedNameError struct {
	Role NameRole
	Name string
}

// Error names the refused name.
func (e *MalformedNameError) Error() string {
	return fmt.Sprintf("lifecycle request: malformed %s name %q", e.Role, e.Name)
}

// AlreadyRegisteredError refuses a kind or a source whose name is taken.
type AlreadyRegisteredError struct {
	Role NameRole
	Name string
}

// Error names the name already taken.
func (e *AlreadyRegisteredError) Error() string {
	return fmt.Sprintf("lifecycle request: %s %q is already registered", e.Role, e.Name)
}

// BuiltInSourceError refuses to register a source under the name of a built-in
// one.
type BuiltInSourceError struct {
	Source string
}

// Error names the built-in source.
func (e *BuiltInSourceError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q is built in", e.Source)
}

// UnknownError refuses a kind or a source nobody registered, and a source
// whose grant names an action or a reason outside the fixed lists.
type UnknownError struct {
	Role NameRole
	Name string
}

// Error names the unknown name.
func (e *UnknownError) Error() string {
	return fmt.Sprintf("lifecycle request: unknown %s %q", e.Role, e.Name)
}

// EmptyGrantError refuses to register a source that could ask nothing: its
// grant names no action (RoleAction) or no reason (RoleReason).
type EmptyGrantError struct {
	Source string
	Role   NameRole
}

// Error names the source and what its grant lacks.
func (e *EmptyGrantError) Error() string {
	return fmt.Sprintf("lifecycle request: the grant of source %q names no %s", e.Source, e.Role)
}

// InvalidLimitError refuses to register a source whose limit is not a positive
// number of targets in a positive time.
type InvalidLimitError struct {
	Source string
	Limit  Limit
}

// Error names the source and its limit.
func (e *InvalidLimitError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q has an invalid limit of %d targets in %s",
		e.Source, e.Limit.Targets, e.Limit.Window)
}

// LimitRequiredError refuses to register a plugin's source without a limit.
type LimitRequiredError struct {
	Source string
}

// Error names the source.
func (e *LimitRequiredError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q acts as a plugin and has no limit", e.Source)
}

// ManualOffError refuses a request by the source manual while it is off.
type ManualOffError struct{}

// Error says that the source is off.
func (e *ManualOffError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q is off", SourceManual)
}

// NotSourceError refuses a caller that may not act as the source it names.
type NotSourceError struct {
	Source string
	// Err is why the source's rule refused the caller.
	Err error
}

// Error names the source and the rule's reason.
func (e *NotSourceError) Error() string {
	return fmt.Sprintf("lifecycle request: caller may not act as source %q: %v", e.Source, e.Err)
}

// Unwrap returns the rule's reason.
func (e *NotSourceError) Unwrap() error { return e.Err }

// ActionNotGrantedError refuses an action that the source may not ask on the
// kind of target.
type ActionNotGrantedError struct {
	Source string
	Action Action
	Kind   string
}

// Error names the source, the action and the kind.
func (e *ActionNotGrantedError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q may not ask %q on kind %q", e.Source, e.Action, e.Kind)
}

// ReasonNotGrantedError refuses a reason that the source may not give.
type ReasonNotGrantedError struct {
	Source string
	Reason Reason
}

// Error names the source and the reason.
func (e *ReasonNotGrantedError) Error() string {
	return fmt.Sprintf("lifecycle request: source %q may not give reason %q", e.Source, e.Reason)
}
