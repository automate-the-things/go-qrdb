package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// wireIdentityTeardown hands a tenant service the identity releaser and
// auditor DeleteTenant runs, so a deleted tenant's users and roles are
// removed by the delete itself: its identity-index claims live in the
// system namespace, outside the prefix the keyspace reclaim removes
// (go-qrdb#1783). index is the routing services' identity index.
func wireIdentityTeardown(svc any, index tenant.IdentityIndex, sink audit.AuditLogger) {
	wiring, ok := svc.(tenant.IdentityTeardownWiring)
	if !ok {
		return
	}
	if releaser, ok := index.(tenant.IdentityReleaser); ok {
		wiring.SetIdentityReleaser(releaser)
	}
	if auditor := tenant.NewTeardownAuditor(sink); auditor != nil {
		wiring.SetTeardownAuditor(auditor)
	}
}
