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

// auth_factor.go wires the ceremony-time custodian auth-factor service
// (service.AuthFactorServicer, /v1/authfactors/* — consumers like xkms) into
// the daemon's multi-protocol server. It mirrors, construction shape for
// construction shape, user_auth_factor.go's wiring of the user-side service:
// the TENANT-ROUTED service over the same tenant.StoreResolver the served
// user and role services, and the M14 user auth-factor service, already route
// through. Doing so here closes the gap go-qrdb#464 records: this surface was
// the one place left binding to one flat KV after go-qrdb#393 tenant-routed
// everything else in the same two files.
package main

import (
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ErrNoTenantStoreResolverForAuthFactors is returned when the ceremony-time
// custodian auth-factor surface is requested on a daemon that has no tenant
// store resolver. It is a refusal, not a degradation: the resolver IS the
// tenant boundary a custodian enrolment resolves through, so a service built
// without one resolves every tenant's enrolments out of one keyspace — the
// same defect go-qrdb#393 closed for the user-side service.
var ErrNoTenantStoreResolverForAuthFactors = errors.New("qrdbd: auth factor service requires a tenant store resolver")

// buildAuthFactorServiceOption returns the server.ServerOption that wires the
// tenant-routed ceremony/custodian auth-factor service into every protocol
// server (REST, gRPC, QUIC, MCP, Unix).
//
// There is no legacy-record migration, unlike buildUserAuthFactorServiceOption:
// this repository is pre-release alpha and carries no migration guarantee
// across the cutover (owner ruling, go-qrdb#464). Records a previous build
// wrote at the flat "__sys:authfactor/{id}" key are left exactly where they
// are, inert — a resolved store confines every key under "{tenant}/", so they
// are not reachable through the routed service for any tenant, the system
// tenant included. An operator who needs them re-runs the custodian enrolment
// ceremony. See docs/auth-factors/engineering.md.
//
// Returns an error when no resolver is available or the service construction
// itself failed. The caller logs it and continues booting without this
// surface rather than aborting startup, matching buildUserAuthFactorServiceOption:
// serving it unrouted is the defect, not the fallback.
func buildAuthFactorServiceOption(resolver tenant.StoreResolver, factors []authfactors.Factor) (server.ServerOption, error) {
	if resolver == nil {
		return nil, ErrNoTenantStoreResolverForAuthFactors
	}
	svc, err := service.NewRoutingAuthFactorService(service.RoutingAuthFactorServiceConfig{
		Factors:  factors,
		Resolver: resolver,
	})
	if err != nil {
		return nil, err
	}
	return server.WithAuthFactorService(svc), nil
}
