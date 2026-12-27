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
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/abac"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// ServicePrincipals is the service principal store in the three forms a node
// uses: Store is the one its API serves, every verb audited, Resolver is the
// one its authorizer asks when a service makes a call, and Logins is the one
// its authenticator asks which record a presented credential is bound to. The
// last two record nothing.
type ServicePrincipals struct {
	Store    serviceprincipal.Store
	Resolver abac.ServiceResolver
	Logins   auth.ServiceCredentials
}

// BuildServicePrincipals builds the service principal store: routed to each
// tenant's own store through resolver, or, when resolver is nil, over shared
// with its records keyed by tenant. A create on a clustered host waits for
// featuregate.ServicePrincipalRecords, a new credential for
// featuregate.ServicePrincipalCredentials, and a managed principal and a role
// binding for featuregate.ServicePrincipalManaged. credentials is the node's
// credential service, which keeps the secrets of client credentials; without
// one (nil) no client credential is made or accepted. A nil logger audits
// nothing.
func BuildServicePrincipals(resolver tenant.StoreResolver, shared kvstore.KVStore, host service.Host, credentials service.CredentialServicer, logger audit.AuditLogger) (ServicePrincipals, error) {
	var opts []serviceprincipal.Option
	if gate := storedFormRequired(host, featuregate.ServicePrincipalRecords); gate != nil {
		opts = append(opts, serviceprincipal.WithFeatureGate(gate))
	}
	if gate := storedFormRequired(host, featuregate.ServicePrincipalCredentials); gate != nil {
		opts = append(opts, serviceprincipal.WithCredentialGate(gate))
	}
	if gate := storedFormRequired(host, featuregate.ServicePrincipalManaged); gate != nil {
		opts = append(opts, serviceprincipal.WithManagedGate(gate))
	}
	if secrets := service.NewReservedCredentials(credentials); secrets != nil {
		opts = append(opts, serviceprincipal.WithSecretStore(secrets))
	}
	var store serviceprincipal.Store
	var err error
	if resolver != nil {
		store, err = serviceprincipal.NewRoutingStore(resolver, opts...)
	} else {
		store, err = serviceprincipal.NewStore(shared, opts...)
	}
	if err != nil {
		return ServicePrincipals{}, &ServicePrincipalError{Err: err}
	}
	return ServicePrincipals{
		Store:    serviceprincipal.WithAudit(store, logger),
		Resolver: serviceprincipal.NewSubjectResolver(store),
		Logins:   serviceprincipal.LoginLookup(store),
	}, nil
}

// ServicePrincipalError is returned when the service principal store cannot
// be built.
type ServicePrincipalError struct {
	Err error
}

func (e *ServicePrincipalError) Error() string {
	return "lifecycle: service principal store initialization failed: " + e.Err.Error()
}

func (e *ServicePrincipalError) Unwrap() error { return e.Err }
