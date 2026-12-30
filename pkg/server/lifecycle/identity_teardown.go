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

package lifecycle

import (
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// errNoIdentityReleaser is an identity index that cannot release a deleted
// tenant's claims. Wiring nothing would leave those claims routing to the
// deleted tenant, so it fails the boot instead.
var errNoIdentityReleaser = errors.New("lifecycle: identity index has no tenant identity releaser")

// wireIdentityTeardown hands a tenant service the identity releaser,
// counter and auditor DeleteTenant runs, so a deleted tenant's users and
// roles are removed and audited by the delete itself: its identity-index
// claims live in the system namespace, outside the prefix the keyspace
// reclaim removes (go-qrdb#1783). Every failure is returned: there is no
// unwired fallback.
func wireIdentityTeardown(svc any, resolver tenant.StoreResolver, sink audit.AuditLogger) error {
	wiring, ok := svc.(tenant.IdentityTeardownWiring)
	if !ok {
		return nil
	}
	index, err := tenant.NewResolvedIdentityIndex(resolver)
	if err != nil {
		return err
	}
	return wireIdentityTeardownIndex(wiring, index, resolver, sink)
}

func wireIdentityTeardownIndex(wiring tenant.IdentityTeardownWiring, index tenant.IdentityIndex, resolver tenant.StoreResolver, sink audit.AuditLogger) error {
	releaser, ok := index.(tenant.IdentityReleaser)
	if !ok || releaser == nil {
		return errNoIdentityReleaser
	}
	counter, err := tenant.NewIdentityCounter(resolver)
	if err != nil {
		return err
	}
	wiring.SetIdentityReleaser(releaser)
	wiring.SetIdentityCounter(counter)
	if auditor := tenant.NewTeardownAuditor(sink); auditor != nil {
		wiring.SetTeardownAuditor(auditor)
	}
	return nil
}
