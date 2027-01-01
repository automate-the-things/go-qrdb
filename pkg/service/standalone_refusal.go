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

package service

import "github.com/jeremyhahn/go-qrdb/pkg/backend"

// refuseStandalone refuses the cluster verb op on a standalone node, whose
// host is a *backend.LocalBackend: it has no replicas, members or shards to
// act on, and an empty or successful answer would claim otherwise
// (docs/clustering/api.md). A caller runs its permission and tenant checks
// first, so the refusal tells an unauthorised caller nothing.
func refuseStandalone(host any, op string) error {
	if _, ok := host.(*backend.LocalBackend); ok {
		return &backend.ClusterOperationError{Op: op}
	}
	return nil
}
