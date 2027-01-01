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

package quic

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/internal/tenantseal"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// ---------------------------------------------------------------------------
// Per-(tenant, database) service resolvers
//
// Each resolver reads the tenant (from the authenticated identity) and the
// database (from the request frame, bound to ctx in handleStream) out of ctx
// and delegates to the configured Registry. When no registry is configured the
// resolver falls back to the singleton service field, preserving backward
// compatibility with single-database and embedded deployments. When the
// singleton is also nil a ServiceNotConfiguredError is returned (mapped to
// StatusUnimplemented). This mirrors the gRPC scope resolvers so every
// transport resolves the same per-(tenant, database) keyspace.
// ---------------------------------------------------------------------------

// kvSvcFor resolves the KVServicer for the (tenant, db) scope in ctx.
func (s *Server) kvSvcFor(ctx context.Context) (service.KVServicer, error) {
	if s.registry == nil {
		if s.kvSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "kv"}
		}
		return s.kvSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.KVService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// mvccSvcFor resolves the MVCCKVServicer for the (tenant, db) scope in ctx.
func (s *Server) mvccSvcFor(ctx context.Context) (service.MVCCKVServicer, error) {
	if s.registry == nil {
		if s.mvccSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "mvcc"}
		}
		return s.mvccSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.MVCCService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// txSvcFor resolves the TransactionServicer for the (tenant, db) scope in ctx.
func (s *Server) txSvcFor(ctx context.Context) (service.TransactionServicer, error) {
	if s.registry == nil {
		if s.txSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "transaction"}
		}
		return s.txSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.TransactionService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// batchSvcFor resolves the BatchServicer for the (tenant, db) scope in ctx.
func (s *Server) batchSvcFor(ctx context.Context) (service.BatchServicer, error) {
	if s.registry == nil {
		if s.batchSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "batch"}
		}
		return s.batchSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.BatchService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// watchSvcFor resolves the WatchServicer for the (tenant, db) scope in ctx.
func (s *Server) watchSvcFor(ctx context.Context) (service.WatchServicer, error) {
	if s.registry == nil {
		if s.watchSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "watch"}
		}
		return s.watchSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.WatchService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// leaseSvcFor resolves the LeaseServicer for the (tenant, db) scope in ctx.
func (s *Server) leaseSvcFor(ctx context.Context) (lease.LeaseServicer, error) {
	if s.registry == nil {
		if s.leaseSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "lease"}
		}
		return s.leaseSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.LeaseService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// indexSvcFor resolves the IndexServicer for the (tenant, db) scope in ctx.
func (s *Server) indexSvcFor(ctx context.Context) (index.IndexServicer, error) {
	if s.registry == nil {
		if s.indexSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "index"}
		}
		return s.indexSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.IndexService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// tsSvcFor resolves the TimeSeriesServicer for the (tenant, db) scope in ctx.
func (s *Server) tsSvcFor(ctx context.Context) (timeseries.TimeSeriesServicer, error) {
	if s.registry == nil {
		if s.tsSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "timeseries"}
		}
		return s.tsSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.TimeSeriesService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// vectorSvcFor resolves the VectorServicer for the (tenant, db) scope in ctx.
func (s *Server) vectorSvcFor(ctx context.Context) (service.VectorServicer, error) {
	if s.registry == nil {
		if s.vectorSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "vector"}
		}
		return s.vectorSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.VectorService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// lockSvcFor resolves the LockServicer for the (tenant, db) scope in ctx.
//
// Before go-qrdb#455 the lock frames called one process-wide servicer built
// over the raw, un-namespaced engines. A lock key is "__sys:lock/{key}" with
// the key supplied by the caller and no tenant segment, so under prefix
// isolation two tenants locking the same name took the same lock -- and
// List, Status and LockHeldError handed each of them the other's lock names
// and holder IDs. When no registry is configured the singleton is returned
// unchanged -- the single-tenant composition, where the whole store and the
// caller's own keyspace coincide.
func (s *Server) lockSvcFor(ctx context.Context) (service.LockServicer, error) {
	if s.registry == nil {
		if s.lockSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "lock"}
		}
		return s.lockSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.LockService, tenant.FromContext(ctx), tenant.DatabaseFromContext(ctx))
}

// collectionSvcFor resolves the CollectionServicer for the (tenant, database)
// scope of this request. The database is passed in rather than read from the
// stream's database scope: every collection frame names its database in the
// request message, and that is the database whose keyspace the operation must
// resolve into.
//
// Before go-qrdb#441 this surface held one process-wide servicer built over
// the raw, un-namespaced engines, so two tenants naming the same database and
// collection read and wrote the same documents. When no registry is configured
// the singleton is returned unchanged -- the single-tenant composition, where
// the whole store and the caller's own keyspace coincide.
func (s *Server) collectionSvcFor(ctx context.Context, database string) (service.CollectionServicer, error) {
	if s.registry == nil {
		if s.collectionSvc == nil {
			return nil, &ServiceNotConfiguredError{Service: "collection"}
		}
		return s.collectionSvc, nil
	}
	return tenantseal.Resolve(ctx, s.registry.CollectionService, tenant.FromContext(ctx), database)
}
