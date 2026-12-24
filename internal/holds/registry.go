// Copyright 2026 Jeremy Hahn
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

// Package holds is the one hold mechanism for every kind of target: a source
// holds a target, and the target is active only while no hold on it stands.
// The embedder names the kinds of target and the sources; this package names
// none of them.
package holds

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// maxRegisteredNameLen bounds the name of a kind or a source.
const maxRegisteredNameLen = 64

// registeredName is the form of a kind's and a source's name. Both are parts
// of a hold's key, so neither may carry a separator, a space or a control
// character, and one name has one spelling.
var registeredName = regexp.MustCompile(`^[a-z]([a-z0-9._-]*[a-z0-9])?$`)

// errNoIdentity is why a caller with no identity may act as no source.
var errNoIdentity = errors.New("no authenticated identity")

// NameRole says which of the two registered names an error is about.
type NameRole string

const (
	// RoleKind is the name of a kind of target.
	RoleKind NameRole = "kind"
	// RoleSource is the name of a source.
	RoleSource NameRole = "source"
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

// UnregisteredError refuses a kind or a source nobody registered.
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

// Registry holds the kinds of target and the sources the embedder registered.
// It is safe for concurrent use, and names may be registered while it answers.
// Nothing is ever unregistered.
type Registry struct {
	mu      sync.RWMutex
	kinds   map[string]struct{}
	sources map[string]ActRule
}

// NewRegistry returns a registry with no kind and no source.
func NewRegistry() *Registry {
	return &Registry{
		kinds:   make(map[string]struct{}),
		sources: make(map[string]ActRule),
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

// RegisterSource registers a source and its rule of who may act as it. It
// refuses a malformed name (*MalformedNameError), a nil rule
// (*MissingRuleError) and a name already taken (*AlreadyRegisteredError).
func (r *Registry) RegisterSource(source string, rule ActRule) error {
	if !validRegisteredName(source) {
		return &MalformedNameError{Role: RoleSource, Name: source}
	}
	if rule == nil {
		return &MissingRuleError{Source: source}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, taken := r.sources[source]; taken {
		return &AlreadyRegisteredError{Role: RoleSource, Name: source}
	}
	r.sources[source] = rule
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

// MayAct asks the source's own rule whether id may act as the source. It
// returns nil when the rule allows it, an *UnregisteredError for a source
// nobody registered, and a *NotSourceError when the rule refuses or id is nil.
func (r *Registry) MayAct(ctx context.Context, source string, id *auth.Identity) error {
	r.mu.RLock()
	rule, ok := r.sources[source]
	r.mu.RUnlock()
	if !ok {
		return &UnregisteredError{Role: RoleSource, Name: source}
	}
	if id == nil {
		return &NotSourceError{Source: source, Err: errNoIdentity}
	}
	// The rule is the embedder's code: it runs outside the lock, so it may
	// take its time or use the registry itself.
	if err := rule(ctx, id); err != nil {
		return &NotSourceError{Source: source, Err: err}
	}
	return nil
}

// validRegisteredName reports whether name has the form of a kind or a source.
func validRegisteredName(name string) bool {
	return len(name) <= maxRegisteredNameLen && registeredName.MatchString(name)
}
