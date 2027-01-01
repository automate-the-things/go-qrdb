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

// Package lifecyclerequest decides who may ask for a lifecycle action on a
// target, such as suspending a tenant, and for what. A Registry holds the
// kinds of target and the sources, and answers whether a caller may make a
// request as the source it names. The package changes no target and writes no
// record, and nothing in go-qrdb uses it yet.
package lifecyclerequest

import (
	"context"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Registry holds the kinds of target and the sources: the two built-in ones,
// those a layer above registers in the process, and the deployment's, which
// are replaced as one set. It is safe for concurrent use, and may be changed
// while it answers.
type Registry struct {
	authorizer auth.Authorizer
	builtIn    map[string]Source

	mu         sync.RWMutex
	kinds      map[string]struct{}
	registered map[string]Source
	deployment map[string]Source
	manual     bool
}

// NewRegistry returns a registry that knows no kind of target and the two
// built-in sources, with SourceManual off. The authorizer decides whether a
// person holds the permission to act as SourceManual; a nil one is refused
// (*AuthorizerRequiredError).
func NewRegistry(authorizer auth.Authorizer) (*Registry, error) {
	if authorizer == nil {
		return nil, &AuthorizerRequiredError{}
	}
	return &Registry{
		authorizer: authorizer,
		builtIn:    builtInSources(),
		kinds:      make(map[string]struct{}),
		registered: make(map[string]Source),
	}, nil
}

// RegisterKind registers a kind of target for good. It refuses a malformed
// name (*MalformedNameError) and one already taken (*AlreadyRegisteredError).
func (r *Registry) RegisterKind(kind string) error {
	if !validName(registeredName, kind) {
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

// RegisterSource registers a source of a layer above for good. It refuses a
// malformed name of the source or its principal (*MalformedNameError), a
// built-in source's name (*BuiltInSourceError), a name already taken
// (*AlreadyRegisteredError), a grant with no action or no reason
// (*EmptyGrantError) or with one that is unknown, or on a kind nobody
// registered (*UnknownError), a limit that is not positive
// (*InvalidLimitError), and a plugin's source with no limit
// (*LimitRequiredError).
func (r *Registry) RegisterSource(source Source) error {
	source = source.clone()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := source.validate(r.kinds); err != nil {
		return err
	}
	if r.taken(source.Name, r.deployment) {
		return &AlreadyRegisteredError{Role: RoleSource, Name: source.Name}
	}
	r.registered[source.Name] = source
	return nil
}

// ReplaceDeploymentSources makes sources the whole set of the deployment's
// sources, in one step: a request is answered by the set before or the set
// after. It refuses what RegisterSource refuses, and a name that stands twice
// in the set (*AlreadyRegisteredError); a refusal leaves the earlier set. The
// built-in sources and those a layer registered are not touched.
func (r *Registry) ReplaceDeploymentSources(sources []Source) error {
	next := make(map[string]Source, len(sources))
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, source := range sources {
		source = source.clone()
		if err := source.validate(r.kinds); err != nil {
			return err
		}
		if r.taken(source.Name, next) {
			return &AlreadyRegisteredError{Role: RoleSource, Name: source.Name}
		}
		next[source.Name] = source
	}
	r.deployment = next
	return nil
}

// SetManual switches SourceManual on or off.
func (r *Registry) SetManual(on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.manual = on
}

// Check returns nil when id may make req, and refuses, in this order, a kind
// or a source nobody registered (*UnknownError), SourceManual while it is off
// (*ManualOffError), a caller that may not act as the source
// (*NotSourceError), an action the source may not ask on the kind
// (*ActionNotGrantedError) and a reason it may not give
// (*ReasonNotGrantedError). So a caller that may not act as the source learns
// nothing of its grant.
//
// It does not say whether the target exists or may be one, and it does not
// count against the source's limit.
func (r *Registry) Check(ctx context.Context, id *auth.Identity, req Request) error {
	source, err := r.lookup(req.Kind, req.Source)
	if err != nil {
		return err
	}
	// The authorizer may read a store, so it is asked outside the lock.
	if err := source.mayAct(ctx, r.authorizer, id, req.Target); err != nil {
		return &NotSourceError{Source: source.Name, Err: err}
	}
	if !slices.Contains(source.Grants, Grant{Action: req.Action, Kind: req.Kind}) {
		return &ActionNotGrantedError{Source: source.Name, Action: req.Action, Kind: req.Kind}
	}
	if !slices.Contains(source.Reasons, req.Reason) {
		return &ReasonNotGrantedError{Source: source.Name, Reason: req.Reason}
	}
	return nil
}

// lookup returns the source name once kind and name are known and the source
// is not off. A stored source is never changed in place, so the one returned
// is read without the lock.
func (r *Registry) lookup(kind, name string) (Source, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.kinds[kind]; !ok {
		return Source{}, &UnknownError{Role: RoleKind, Name: kind}
	}
	if name == SourceManual && !r.manual {
		return Source{}, &ManualOffError{}
	}
	for _, sources := range []map[string]Source{r.builtIn, r.registered, r.deployment} {
		if source, ok := sources[name]; ok {
			return source, nil
		}
	}
	return Source{}, &UnknownError{Role: RoleSource, Name: name}
}

// taken reports whether a layer registered name or deployment holds it. The
// caller holds the lock.
func (r *Registry) taken(name string, deployment map[string]Source) bool {
	_, registered := r.registered[name]
	_, deployed := deployment[name]
	return registered || deployed
}
