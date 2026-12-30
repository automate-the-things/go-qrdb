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

package holds

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// maxRegisteredNameLen bounds the name of a kind or a source, and a reason.
const maxRegisteredNameLen = 64

// registeredName is the form of a kind's and a source's name, and of a reason.
// The first two are parts of a hold's key, so neither may carry a separator, a
// space or a control character, and one name has one spelling.
var registeredName = regexp.MustCompile(`^[a-z]([a-z0-9._-]*[a-z0-9])?$`)

// errNoIdentity is why a caller with no identity may act as no source.
var errNoIdentity = errors.New("no authenticated identity")

// NameRole says which of the registered names an error is about.
type NameRole string

const (
	// RoleKind is the name of a kind of target.
	RoleKind NameRole = "kind"
	// RoleSource is the name of a source.
	RoleSource NameRole = "source"
	// RoleReason is the code of a reason.
	RoleReason NameRole = "reason"
)

// ActRule is a source's own rule of who may act as it. It returns nil to allow
// id and an error to refuse it; a rule that cannot decide returns an error.
// It is called on every request to act as the source, concurrently, and must
// treat id as read-only.
type ActRule func(ctx context.Context, id *auth.Identity) error

// MalformedNameError refuses to register a name that is not 1 to 64
// lower-case letters, digits, dots, underscores and hyphens, starting with a
// letter and ending with a letter or digit.
type MalformedNameError struct {
	Role NameRole
	Name string
}

// Error names the refused name.
func (e *MalformedNameError) Error() string {
	return fmt.Sprintf("holds: malformed %s name %q", e.Role, e.Name)
}

// AlreadyRegisteredError refuses to register a name a second time, so that no
// layer takes over another's kind, or replaces the rule of another's source.
type AlreadyRegisteredError struct {
	Role NameRole
	Name string
}

// Error names the name already taken.
func (e *AlreadyRegisteredError) Error() string {
	return fmt.Sprintf("holds: %s %q is already registered", e.Role, e.Name)
}

// MissingRuleError refuses to register a source without a rule of who may act
// as it.
type MissingRuleError struct {
	Source string
}

// Error names the source.
func (e *MissingRuleError) Error() string {
	return fmt.Sprintf("holds: source %q has no rule of who may act as it", e.Source)
}

// MissingReasonError refuses to register a source without a reason it may
// give: it could place no hold.
type MissingReasonError struct {
	Source string
}

// Error names the source.
func (e *MissingReasonError) Error() string {
	return fmt.Sprintf("holds: source %q has no reason it may give", e.Source)
}

// UnregisteredError refuses a kind or a source nobody registered, and a reason
// that the hold's source did not register.
type UnregisteredError struct {
	Role NameRole
	Name string
}

// Error names the unregistered name.
func (e *UnregisteredError) Error() string {
	return fmt.Sprintf("holds: %s %q is not registered", e.Role, e.Name)
}

// NotSourceError refuses a caller that the source's own rule does not let act
// as it.
type NotSourceError struct {
	Source string
	// Err is the rule's reason.
	Err error
}

// Error names the source and the rule's reason.
func (e *NotSourceError) Error() string {
	return fmt.Sprintf("holds: caller may not act as source %q: %v", e.Source, e.Err)
}

// Unwrap returns the rule's reason.
func (e *NotSourceError) Unwrap() error { return e.Err }

// registeredSource is what a source was registered with.
type registeredSource struct {
	rule    ActRule
	reasons map[Reason]struct{}
}

// Registry holds the kinds of target and the sources the embedder registered,
// each source with its rule and its reasons.
// It is safe for concurrent use, and names may be registered while it answers.
// Nothing is ever unregistered.
type Registry struct {
	mu      sync.RWMutex
	kinds   map[string]struct{}
	sources map[string]registeredSource
}

// NewRegistry returns a registry with no kind and no source.
func NewRegistry() *Registry {
	return &Registry{
		kinds:   make(map[string]struct{}),
		sources: make(map[string]registeredSource),
	}
}

// RegisterKind registers a kind of target. It refuses a malformed name
// (*MalformedNameError) and one already taken (*AlreadyRegisteredError).
func (r *Registry) RegisterKind(kind string) error {
	if !validRegisteredName(kind) {
		return &MalformedNameError{Role: RoleKind, Name: kind}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, taken := r.kinds[kind]; taken {
		return &AlreadyRegisteredError{Role: RoleKind, Name: kind}
	}
	r.kinds[kind] = struct{}{}
	return nil
}

// RegisterSource registers a source, its rule of who may act as it and the
// reasons it may give, at least one. It refuses a malformed name or reason
// (*MalformedNameError), a nil rule (*MissingRuleError), no reason
// (*MissingReasonError) and a name already taken (*AlreadyRegisteredError).
func (r *Registry) RegisterSource(source string, rule ActRule, reasons ...Reason) error {
	if !validRegisteredName(source) {
		return &MalformedNameError{Role: RoleSource, Name: source}
	}
	if rule == nil {
		return &MissingRuleError{Source: source}
	}
	if len(reasons) == 0 {
		return &MissingReasonError{Source: source}
	}
	own := make(map[Reason]struct{}, len(reasons))
	for _, reason := range reasons {
		if !validRegisteredName(string(reason)) {
			return &MalformedNameError{Role: RoleReason, Name: string(reason)}
		}
		own[reason] = struct{}{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, taken := r.sources[source]; taken {
		return &AlreadyRegisteredError{Role: RoleSource, Name: source}
	}
	r.sources[source] = registeredSource{rule: rule, reasons: own}
	return nil
}

// Check refuses a hold whose kind or source is not registered, with an
// *UnregisteredError that says which.
func (r *Registry) Check(kind, source string) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.kinds[kind]; !ok {
		return &UnregisteredError{Role: RoleKind, Name: kind}
	}
	if _, ok := r.sources[source]; !ok {
		return &UnregisteredError{Role: RoleSource, Name: source}
	}
	return nil
}

// checkReason refuses, with an *UnregisteredError, a reason that source did not
// register.
func (r *Registry) checkReason(source string, reason Reason) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.sources[source].reasons[reason]; !ok {
		return &UnregisteredError{Role: RoleReason, Name: string(reason)}
	}
	return nil
}

// MayAct asks the source's own rule whether id may act as the source. It
// returns nil when the rule allows it, an *UnregisteredError for a source
// nobody registered, and a *NotSourceError when the rule refuses or id is nil.
func (r *Registry) MayAct(ctx context.Context, source string, id *auth.Identity) error {
	r.mu.RLock()
	registered, ok := r.sources[source]
	r.mu.RUnlock()
	if !ok {
		return &UnregisteredError{Role: RoleSource, Name: source}
	}
	if id == nil {
		return &NotSourceError{Source: source, Err: errNoIdentity}
	}
	// The rule is the embedder's code: it runs outside the lock, so it may
	// take its time or use the registry itself.
	if err := registered.rule(ctx, id); err != nil {
		return &NotSourceError{Source: source, Err: err}
	}
	return nil
}

// validRegisteredName reports whether name has the form of a kind, a source or a
// reason.
func validRegisteredName(name string) bool {
	return len(name) <= maxRegisteredNameLen && registeredName.MatchString(name)
}
