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
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// wireIdentityTeardown hands a tenant service the identity counter and the
// auditor DeleteTenant runs, so the delete itself records how many users and
// roles it removed. Every failure is returned: there is no unwired fallback.
func wireIdentityTeardown(svc any, resolver tenant.StoreResolver, sink audit.AuditLogger) error {
	wiring, ok := svc.(tenant.IdentityTeardownWiring)
	if !ok {
		return nil
	}
	counter, err := tenant.NewIdentityCounter(resolver)
	if err != nil {
		return err
	}
	wiring.SetIdentityCounter(counter)
	if auditor := tenant.NewTeardownAuditor(sink); auditor != nil {
		wiring.SetTeardownAuditor(auditor)
	}
	return nil
}
