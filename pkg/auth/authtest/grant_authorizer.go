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

package authtest

import (
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// GrantAuthorizer is an auth.Authorizer that permits an identity exactly the
// "resource:action" pairs granted to its subject, and only in its own tenant:
// the confinement the RBAC authorizer applies to a tenant-scoped grant. It
// records every subject it evaluated, so a test can prove an identity was
// never consulted.
type GrantAuthorizer struct {
	mu        sync.Mutex
	grants    map[string]map[string]bool
	evaluated []string
}

var _ auth.Authorizer = (*GrantAuthorizer)(nil)

// NewGrantAuthorizer returns a GrantAuthorizer granting each subject the
// listed "resource:action" permissions.
func NewGrantAuthorizer(grants map[string][]string) *GrantAuthorizer {
	g := &GrantAuthorizer{grants: make(map[string]map[string]bool, len(grants))}
	for subject, perms := range grants {
		set := make(map[string]bool, len(perms))
		for _, p := range perms {
			set[p] = true
		}
		g.grants[subject] = set
	}
	return g
}

// Authorize implements auth.Authorizer.
func (g *GrantAuthorizer) Authorize(ctx context.Context, id *auth.Identity, resource, action string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.evaluated = append(g.evaluated, id.Subject)
	if tenant.FromContext(ctx) != id.TenantID {
		return auth.ErrUnauthorized
	}
	if g.grants[id.Subject][resource+":"+action] {
		return nil
	}
	return auth.ErrUnauthorized
}

// Evaluated reports whether subject was ever evaluated.
func (g *GrantAuthorizer) Evaluated(subject string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, s := range g.evaluated {
		if s == subject {
			return true
		}
	}
	return false
}
