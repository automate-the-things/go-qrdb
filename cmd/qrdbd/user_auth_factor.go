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

// user_auth_factor.go wires the M14 user-side auth-factor service
// (service.UserAuthFactorServicer) into the daemon's multi-protocol server.
// It mirrors, construction shape for construction shape, how the SDK's
// embedded node wires the same service: the TENANT-ROUTED service over the
// same tenant.StoreResolver the served user and role services route through.
// Doing so here gives "qrdb auth login" / "qrdb auth factor
// add|list|rotate|relabel|remove" a working surface against a standalone
// qrdbd daemon identical to what they already have against an embedded node —
// including the tenant boundary (go-qrdb#393).
package main

import (
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ErrNoTenantStoreResolver is returned when the user-side auth-factor surface
// is requested on a daemon that has no tenant store resolver. It is a refusal,
// not a degradation: the resolver IS the tenant boundary of factor resolution,
// so a service built without one resolves every tenant's credentials out of
// one keyspace, which is the defect go-qrdb#393 closes.
var ErrNoTenantStoreResolver = errors.New("qrdbd: user auth-factor service requires a tenant store resolver")

// buildUserAuthFactorServiceOption returns the server.ServerOption that wires the tenant-routed service into every protocol server (REST, gRPC,
// QUIC, MCP, Unix).
//
// UserStateUpdater is left nil, exactly matching the embedded-transport
// wiring: force-removing a user's last factor still revokes the factor, it
// just does not flip a user-active flag on this path either, keeping the
// daemon and embedded surfaces identical.
//
// Returns an error when no resolver is available. Callers log it and continue
// booting without the M14 surface rather than aborting startup: it is an
// additive capability layered on top of the always-present user/role
// management services, and serving it unrouted is the defect, not the fallback.
func buildUserAuthFactorServiceOption(resolver tenant.StoreResolver, trail audit.AuditLogger) (server.ServerOption, error) {
	if resolver == nil {
		return nil, ErrNoTenantStoreResolver
	}
	svc, err := service.NewRoutingUserAuthFactorService(service.RoutingUserAuthFactorServiceConfig{
		Resolver:    resolver,
		AuditLogger: trail,
	})
	if err != nil {
		return nil, err
	}
	return server.WithUserAuthFactorService(svc), nil
}
