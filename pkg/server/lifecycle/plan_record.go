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
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// planRecordRequired returns the activation check tenant.WithPlanRecord takes
// on host: nil when a tenant's record can hold what the layers above go-qrdb
// keep on it, else why not. A nil host and a standalone node, which is its own
// whole cluster, gate nothing. A clustered node waits for
// featuregate.TenantPlanRecord, judged cluster-wide, and a clustered host that
// gates no features cannot tell, so it refuses.
func planRecordRequired(host service.Host) func() error {
	if host == nil || standaloneHost(host) {
		return nil
	}
	gated, ok := host.(service.FeatureGatedHost)
	return func() error {
		if ok && gated.FeatureEnabled(0, featuregate.TenantPlanRecord) {
			return nil
		}
		return &feature.NotActiveError{Feature: featuregate.TenantPlanRecord}
	}
}

// planGrants resolves a plan of the node's catalogue to what it grants, over
// the deployment's default entitlements.
func planGrants(infra Infra) func(id string) (quota.Grant, error) {
	dimensions := infra.Dimensions
	if dimensions == nil {
		dimensions = quota.NewRegistry(false)
	}
	return func(id string) (quota.Grant, error) {
		quotas, entitlements, err := infra.Plans.Resolve(dimensions, id, infra.DefaultTenantEntitlements)
		if err != nil {
			return quota.Grant{}, err
		}
		return quota.Grant{Plan: id, Quotas: quotas, Entitlements: entitlements}, nil
	}
}
