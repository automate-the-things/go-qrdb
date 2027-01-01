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

package node

import (
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
)

// tenantEntitlements returns the default entitlements of a tenant that has
// none of its own: WithDefaultTenantEntitlements when the embedder set it,
// else the configuration's tenant.default_entitlements -- exactly what qrdbd
// applies from the same configuration.
func (n *Node) tenantEntitlements(cfg *qrdbconfig.Config) *quota.Entitlements {
	if n.defaultTenantEntitlements != nil {
		return n.defaultTenantEntitlements
	}
	return cfg.Tenant.DefaultEntitlements.ToEntitlements()
}

// nodePlans returns the node's catalogue of plans: the configuration's
// tenant.plans when it is given, which an empty list is, else the plans the
// embedding program ships. A catalogue with an error in it is refused. An
// embedding program states every layer it holds, so a dimension nobody
// registered is an error here.
func nodePlans(cfg *qrdbconfig.Config, shipped quota.Catalogue) (quota.Catalogue, error) {
	plans := cfg.Tenant.Plans
	if plans == nil {
		plans = shipped
	}
	if err := plans.Validate(quota.NewRegistry(false)); err != nil {
		return nil, &qrdbconfig.ValidationError{Field: "tenant.plans", Reason: err.Error(), Err: err}
	}
	return plans, nil
}
