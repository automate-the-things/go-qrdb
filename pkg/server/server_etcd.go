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

//go:build qrdb_etcd

package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/api/etcd"
	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func init() {
	startEtcdServerFn = startEtcdOn
	prepareEtcdServerFn = prepareEtcd
	stopEtcdServerFn = stopEtcd
}

// startEtcd is startEtcdOn for a database it resolves itself.
func startEtcd(s *Server, tenantID, dbName string, cfg *database.EtcdConfig) (EtcdProtocolServer, error) {
	return startEtcdOn(s, tenantID, dbName, nil, cfg)
}

// startEtcdOn creates and starts an etcd protocol server for tenantID's
// database dbName: prepareEtcd and the start it returns.
func startEtcdOn(s *Server, tenantID, dbName string, db *database.Database, cfg *database.EtcdConfig) (EtcdProtocolServer, error) {
	start, err := prepareEtcd(s, tenantID, dbName, db, cfg)
	if err != nil {
		return nil, err
	}
	return start()
}

// prepareEtcd resolves what an etcd protocol server for tenantID's database
// dbName needs, and returns the function that starts it. Only start binds the
// listener's address, and it resolves nothing more, so a caller replacing a
// running listener stops that one once nothing is left to resolve.
//
// The listener is confined to exactly that database: its MVCC, transaction,
// watch and lease services are resolved through the same per-(tenant,
// database) service registry every other transport uses, for the database's
// owning tenant, so it sees the "<tenant>/<database>/" keyspace of the shared
// shard -- or the tenant's own store under volume and raft isolation -- and
// nothing else. It refuses when that confinement or the node's
// authentication is unavailable, rather than serve the raw store or an
// unauthenticated port, and when the database has no transaction service.
//
// db is the database the caller already resolved, or nil to have it looked
// up here (GetOwned). A caller holding etcdMu passes it: GetOwned reconciles
// the database with its catalog record and can wait for the etcd observer --
// applyEtcdConfig, which takes etcdMu.
func prepareEtcd(s *Server, tenantID, dbName string, db *database.Database, cfg *database.EtcdConfig) (start func() (EtcdProtocolServer, error), err error) {
	if err := etcd.ValidateConfig(cfg); err != nil {
		return nil, err
	}
	if s.opts.tlsConfig == nil || s.opts.authMW == nil {
		return nil, &etcd.AuthRequiredError{Database: dbName}
	}
	if s.opts.dbManager == nil {
		return nil, &etcd.ScopeUnavailableError{Database: dbName, Reason: "no database catalog is configured"}
	}
	// The listener serves one tenant's database, so it is looked up as that
	// tenant's: by name alone it is ambiguous once another tenant holds a
	// database of the same name.
	if db == nil {
		resolved, err := s.opts.dbManager.GetOwned(dbName, tenantID)
		if err != nil {
			return nil, err
		}
		db = resolved
	}
	owner := tenantid.Normalize(db.TenantID())
	// The etcd compatibility listener is raft-only (capabilities.Etcd). A
	// standalone node serves the MVCC, watch and lease families it would
	// confine to, but not this product surface; see WithStandaloneMode.
	if s.opts.standaloneMode {
		return nil, notImplemented("etcd", StandaloneModeHint)
	}
	reg := s.buildServiceRegistry()
	if reg == nil {
		return nil, &etcd.ScopeUnavailableError{Database: dbName, Reason: "no per-database service registry is configured"}
	}

	opts, err := etcdScopedServices(reg, owner, dbName)
	if err != nil {
		return nil, err
	}
	opts = append(opts,
		etcd.WithTLS(s.opts.tlsConfig),
		etcd.WithClientLimiter(s.clientLimit),
		etcd.WithRequestAuthorizer(&etcdRequestAuthorizer{mw: s.opts.authMW, reg: reg, mgr: s.opts.dbManager, owner: owner, db: dbName, logger: s.logger, streams: s.clusterSealStreams(), nodeRefusal: s.nodeRefusal, streamRefusal: etcdStreamRefusal(reg, owner, dbName)}),
	)
	if s.adminSvc != nil {
		opts = append(opts, etcd.WithAdmin(s.adminSvc))
	}
	group, err := etcdServingGroup(reg, owner, dbName, db.ShardID())
	if err != nil {
		return nil, err
	}
	opts = append(opts, etcd.WithServingGroup(group))

	srv := etcd.NewServer(dbName, cfg.ListenAddr, opts...)
	return func() (EtcdProtocolServer, error) {
		if err := srv.Start(); err != nil {
			return nil, err
		}

		s.etcdServers.Store(newEtcdServerKey(owner, dbName), srv)
		s.logger.Info("etcd server started", "database", dbName, "tenant", owner, "addr", srv.Addr())

		return srv, nil
	}, nil
}

// etcdScopedServices resolves the etcd listener's engines for (owner, db)
// through reg. MVCC and transactions are required: every etcd put and delete
// takes its answer from one transaction entry, so a database without either
// refuses the start. A watch or lease engine the database does not serve (a
// capability refusal) is left out, so the listener does not register that
// etcd service; any other resolution error -- a sealed database, an unwired
// isolation backend -- refuses the start.
func etcdScopedServices(reg service.Registry, owner, db string) ([]etcd.ServerOption, error) {
	mvcc, err := reg.MVCCService(owner, db)
	if err != nil {
		return nil, err
	}
	opts := []etcd.ServerOption{etcd.WithMVCC(mvcc)}
	tx, err := reg.TransactionService(owner, db)
	if err != nil {
		return nil, fmt.Errorf("etcd: transaction service of database %q: %w", db, err)
	}
	opts = append(opts, etcd.WithTransaction(tx))
	if w, err := reg.WatchService(owner, db); err == nil {
		opts = append(opts, etcd.WithWatch(w))
	} else if !isCapabilityRefusal(err) {
		return nil, err
	}
	if l, err := reg.LeaseService(owner, db); err == nil {
		opts = append(opts, etcd.WithLease(l))
	} else if !isCapabilityRefusal(err) {
		return nil, err
	}
	return opts, nil
}

// etcdServingGroup returns the Raft group whose store serves db, found the
// way a data-plane request finds it: a raft-isolated tenant's database is
// its own dedicated group (issued, its catalog record's ShardID), and a database on the shared
// store is the system group (shard.ShardKV) that replicates that store,
// whatever backend its catalog record names. A database served from a store
// on one node only has no Raft group, so it returns 0 and Status and
// MemberList refuse with Unavailable.
func etcdServingGroup(reg service.Registry, owner, dbName string, issued uint64) (uint64, error) {
	placed, ok := reg.(storePlacementResolver)
	if !ok {
		return 0, nil
	}
	where, err := placed.storePlacement(owner, dbName)
	if err != nil {
		return 0, err
	}
	switch where {
	case service.StorePlacementShard:
		return issued, nil
	case service.StorePlacementShared:
		return shard.ShardKV, nil
	default:
		return 0, nil
	}
}

// storePlacementResolver reports where a (tenant, database) pair's store
// lives, resolved exactly as a data-plane request for it is resolved.
type storePlacementResolver interface {
	storePlacement(tenantID, db string) (service.StorePlacement, error)
}

// storePlacement resolves (tenantID, db) as every data-plane view does and
// reports the placement of the store that serves it.
func (r *restServiceRegistry) storePlacement(tenantID, db string) (service.StorePlacement, error) {
	svcs, err := r.resolve(tenantID, db)
	if err != nil {
		return "", err
	}
	return svcs.Placement, nil
}

// isCapabilityRefusal reports whether err is the registry's "this database
// does not serve that engine" answer.
func isCapabilityRefusal(err error) bool {
	var cue *service.CapabilityUnsupportedError
	return errors.As(err, &cue)
}

// etcdRequestAuthorizer authenticates every etcd RPC with the node's
// authenticator chain, confines it to the database's owning tenant, checks
// the RPC's permission for that tenant, and re-resolves the database so a
// sealed or dropped database is refused on the next request rather than at
// the next restart.
//
// A caller from another tenant is refused with the generic
// etcd.PermissionDeniedError: the refusal must not name the owning tenant or
// the database, which would tell a stranger what the port serves. The detail
// is logged server-side instead.
type etcdRequestAuthorizer struct {
	mw     *authmw.AuthMiddleware
	reg    service.Registry
	mgr    *database.Manager
	owner  string
	db     string
	logger *slog.Logger
	// streams, when non-nil, also ends every etcd stream when the database's
	// tenant, the database or the node barrier is sealed, or this node is cut
	// off from the seal records.
	streams *clusterseal.Streams
	// nodeRefusal, when non-nil, refuses every request and stream open while
	// the node does (Server.nodeRefusal): the etcd listener has no
	// sealed-window middleware of its own.
	nodeRefusal func() error
	// streamRefusal, when non-nil, is the database's own refusal -- its
	// tenant or itself sealed, here or by its record -- re-asked once a
	// stream has subscribed (service.StreamRefuser).
	streamRefusal func() error
}

// refuseIfNodeRefuses answers the node-wide refusal as a gRPC status.
func (a *etcdRequestAuthorizer) refuseIfNodeRefuses() error {
	if a.nodeRefusal == nil {
		return nil
	}
	if err := a.nodeRefusal(); err != nil {
		return status.Error(grpcapi.ServiceErrorCode(err), err.Error())
	}
	return nil
}

var (
	_ etcd.RequestAuthorizer = (*etcdRequestAuthorizer)(nil)
	_ etcd.StreamGuard       = (*etcdRequestAuthorizer)(nil)
)

// GuardStream implements etcd.StreamGuard: a Watch or LeaseKeepAlive stream
// ends, with the sealed refusal or the dropped database's not-found, the
// moment the listener's database stops serving.
func (a *etcdRequestAuthorizer) GuardStream(ctx context.Context) (<-chan struct{}, func() error, error) {
	dbase, err := a.mgr.GetOwned(a.db, a.owner)
	if err != nil {
		return nil, nil, status.Error(grpcapi.ServiceErrorCode(err), err.Error())
	}
	refusal := func() error {
		e := databaseUnservedError(dbase, a.owner, a.db)
		return status.Error(grpcapi.ServiceErrorCode(e), e.Error())
	}
	if a.streams == nil {
		// A stream does not open while the node refuses.
		if err := a.refuseIfNodeRefuses(); err != nil {
			return nil, nil, err
		}
		return dbase.Unserved(), refusal, nil
	}
	// Subscribe FIRST, then ask the refusals: a seal closes its gate before
	// it ends streams, so one landing before the subscription is refused
	// here and one landing after it ends the subscription
	// (clusterseal.Streams.SubscribeServing).
	sub, err := a.streams.SubscribeServing(clusterSealTenant(a.owner), a.db, a.openRefusal)
	if err != nil {
		return nil, nil, err
	}
	ended := make(chan struct{})
	// The stream ends on whichever comes first: the database stops serving,
	// or a seal ends the subscription. ctx is the stream's own, so the
	// merge ends with the stream.
	go func() {
		defer sub.Release()
		select {
		case <-dbase.Unserved():
			close(ended)
		case <-sub.Done():
			close(ended)
		case <-ctx.Done():
		}
	}()
	sealedRefusal := func() error {
		if cause := sub.Cause(); cause != nil {
			return status.Error(grpcapi.ServiceErrorCode(cause), cause.Error())
		}
		return refusal()
	}
	return ended, sealedRefusal, nil
}

// openRefusal is a stream open's refusal, as a gRPC status: the node's, then
// the database's own.
func (a *etcdRequestAuthorizer) openRefusal() error {
	if err := a.refuseIfNodeRefuses(); err != nil {
		return err
	}
	if a.streamRefusal != nil {
		if err := a.streamRefusal(); err != nil {
			return status.Error(grpcapi.ServiceErrorCode(err), err.Error())
		}
	}
	return nil
}

// AuthorizeRequest implements etcd.RequestAuthorizer.
func (a *etcdRequestAuthorizer) AuthorizeRequest(ctx context.Context, perm permission.Permission) (context.Context, error) {
	if err := a.refuseIfNodeRefuses(); err != nil {
		return nil, err
	}
	ctx = withPeerTLSState(ctx)
	ctx, identity, err := a.mw.Authenticate(ctx)
	if err != nil {
		return nil, authmw.GRPCError(err, codes.Unauthenticated)
	}
	if identity == nil {
		return nil, authmw.GRPCError(auth.ErrUnauthenticated, codes.Unauthenticated)
	}
	// The listener serves its owning tenant and no one else -- the system
	// tenant included: there is no cross-tenant database access.
	callerTenant := tenantid.Normalize(identity.TenantID)
	if !database.OwnedBy(a.owner, callerTenant) {
		if a.logger != nil {
			a.logger.Warn("etcd request refused",
				"subject", identity.Subject,
				"err", &etcd.TenantMismatchError{CallerTenant: callerTenant, OwnerTenant: a.owner, Database: a.db})
		}
		return nil, status.Error(codes.PermissionDenied, (&etcd.PermissionDeniedError{}).Error())
	}
	ctx = auth.WithIdentity(ctx, identity)
	if err := a.mw.AuthorizeTenant(ctx, a.owner, perm); err != nil {
		return nil, authmw.GRPCError(err, codes.PermissionDenied)
	}
	if _, err := a.reg.MVCCService(a.owner, a.db); err != nil {
		return nil, status.Error(grpcapi.ServiceErrorCode(err), err.Error())
	}
	return tenant.WithTenantID(ctx, callerTenant), nil
}

// withPeerTLSState stores the gRPC peer's TLS connection state in ctx for
// the mTLS authenticator.
func withPeerTLSState(ctx context.Context) context.Context {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ctx
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return ctx
	}
	return auth.WithTLSState(ctx, &tlsInfo.State)
}

// stopEtcd stops a running etcd protocol server.
func stopEtcd(srv EtcdProtocolServer) {
	srv.Stop()
}

// etcdStreamRefusal returns reg's stream refusal for (owner, db), or nil when
// reg has none.
func etcdStreamRefusal(reg service.Registry, owner, db string) func() error {
	r, ok := reg.(service.StreamRefuser)
	if !ok {
		return nil
	}
	return func() error { return r.StreamRefusal(owner, db) }
}
