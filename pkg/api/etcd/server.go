//go:build qrdb_etcd

// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package etcd provides a per-database etcd-compatible gRPC server. Each
// database with etcd enabled gets its own Server instance bound to its
// shard's service layer (MVCC, Watch, Lease, Transaction).
package etcd

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// Server is a per-database etcd-compatible gRPC server. Each database
// with etcd enabled gets its own Server instance bound to its shard's
// service layer (MVCC, Watch, Lease, Transaction).
type Server struct {
	addr       string
	dbName     string
	grpcServer *grpc.Server
	listener   net.Listener
	logger     *slog.Logger
	opts       serverOptions
	// stopGrace bounds how long Stop lets in-flight RPCs finish; NewServer
	// sets it to defaultStopGrace.
	stopGrace time.Duration
	// stopWork ends the work an RPC hands off beyond its own life (the
	// Maintenance size walk), so none of it outlives Stop against a store
	// that may be closing. Start sets both; Stop calls stopWork.
	work     context.Context
	stopWork context.CancelFunc
	// served is closed when the goroutine Start runs Serve on has
	// returned: Serve has then closed every socket it holds on the address.
	served chan struct{}
}

// serverOptions holds optional dependencies injected via ServerOption.
type serverOptions struct {
	tlsConfig *tls.Config
	clusterID uint64
	memberID  uint64
	shardID   uint64
	mvccSvc   service.MVCCKVServicer
	txSvc     service.TransactionServicer
	watchSvc  service.WatchServicer
	leaseSvc  lease.LeaseServicer
	adminSvc  service.AdminServicer

	// authorizer authenticates and authorizes every RPC. Start refuses to
	// serve without it.
	authorizer RequestAuthorizer

	// clientLimit admits each call by client address before the authorizer
	// runs (go-qrdb#1197); nil admits every call.
	clientLimit *clientlimit.Limiter
}

// WithClientLimiter admits every RPC through l before any other
// interceptor -- authentication included -- runs (go-qrdb#1197), exactly as
// the node's gRPC listener does. Every transport of one server shares the
// same Limiter. Nil, the default, applies no limit.
func WithClientLimiter(l *clientlimit.Limiter) ServerOption {
	return func(o *serverOptions) { o.clientLimit = l }
}

// ServerOption configures optional Server dependencies.
type ServerOption func(*serverOptions)

// WithTLS configures TLS for the etcd gRPC server.
func WithTLS(cfg *tls.Config) ServerOption {
	return func(o *serverOptions) { o.tlsConfig = cfg }
}

// WithClusterID sets the cluster ID used in response headers.
func WithClusterID(id uint64) ServerOption {
	return func(o *serverOptions) { o.clusterID = id }
}

// WithMemberID sets the member ID used in response headers.
func WithMemberID(id uint64) ServerOption {
	return func(o *serverOptions) { o.memberID = id }
}

// WithServingGroup names the Raft group (shard) that serves the database.
// Maintenance.Status reports that group's current term, applied index and
// leader, and Cluster.MemberList lists its members; without it both refuse
// with Unavailable rather than report a value that is not the group's.
func WithServingGroup(shardID uint64) ServerOption {
	return func(o *serverOptions) { o.shardID = shardID }
}

// WithMVCC configures the MVCC key-value service.
func WithMVCC(svc service.MVCCKVServicer) ServerOption {
	return func(o *serverOptions) { o.mvccSvc = svc }
}

// WithTransaction configures the transaction service. A server with an MVCC
// service requires it (see Start).
func WithTransaction(svc service.TransactionServicer) ServerOption {
	return func(o *serverOptions) { o.txSvc = svc }
}

// WithWatch configures the watch service.
func WithWatch(svc service.WatchServicer) ServerOption {
	return func(o *serverOptions) { o.watchSvc = svc }
}

// WithLease configures the lease service.
func WithLease(svc lease.LeaseServicer) ServerOption {
	return func(o *serverOptions) { o.leaseSvc = svc }
}

// WithAdmin configures the admin service for cluster membership.
func WithAdmin(svc service.AdminServicer) ServerOption {
	return func(o *serverOptions) { o.adminSvc = svc }
}

// mvccLeaderCheck answers a require-leader watch from the Raft group
// behind svc; a missing service, or one that cannot say, has no leader to
// vouch for the stream.
func mvccLeaderCheck(svc service.MVCCKVServicer) func(context.Context) bool {
	return func(context.Context) bool { return service.ReportsLeader(svc) }
}

// NewServer creates a new etcd-compatible gRPC server for the named
// database. The server does not start until Start() is called.
func NewServer(dbName, addr string, opts ...ServerOption) *Server {
	s := &Server{
		addr:      addr,
		dbName:    dbName,
		logger:    slog.Default(),
		stopGrace: defaultStopGrace,
	}
	for _, opt := range opts {
		opt(&s.opts)
	}
	return s
}

// Start creates a TCP listener and starts serving etcd gRPC services. It
// refuses with AuthRequiredError when no TLS configuration or no
// RequestAuthorizer is set: the etcd Auth service is a stub, so either gap
// would serve the database to anyone who can reach the port. It also
// refuses, with *RevisionHistoryRequiredError, when the MVCC service reports
// that its state machine keeps no revision history, and with
// *service.CapabilityUnsupportedError when there is an MVCC service but no
// transaction service: every etcd put and delete takes its answer from one
// transaction entry.
func (s *Server) Start() error {
	if s.opts.tlsConfig == nil || s.opts.authorizer == nil {
		return &AuthRequiredError{Database: s.dbName}
	}
	if !keepsRevisionHistory(s.opts.mvccSvc) {
		return &StartError{Addr: s.addr, Err: &RevisionHistoryRequiredError{}}
	}
	if s.opts.mvccSvc != nil && s.opts.txSvc == nil {
		return &StartError{Addr: s.addr, Err: &service.CapabilityUnsupportedError{
			Message: "etcd: the etcd API requires the database's transaction service",
		}}
	}
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return &StartError{Addr: s.addr, Err: err}
	}
	s.listener = lis

	unary, stream := s.admissionChains()
	grpcOpts := []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(s.opts.tlsConfig)),
		grpc.UnaryInterceptor(unary),
		grpc.StreamInterceptor(stream),
	}

	s.grpcServer = grpc.NewServer(grpcOpts...)

	// Register etcd KV service.
	if s.opts.mvccSvc != nil {
		kvSrv := &kvServer{
			mvccSvc:   s.opts.mvccSvc,
			txSvc:     s.opts.txSvc,
			clusterID: s.opts.clusterID,
			memberID:  s.opts.memberID,
			floor:     resolveKeyFloor(s.opts.mvccSvc),
		}
		pb.RegisterKVServer(s.grpcServer, kvSrv)
	}

	// Register etcd Lease service.
	if s.opts.leaseSvc != nil {
		leaseSrv := &leaseServer{
			leaseSvc:  s.opts.leaseSvc,
			clusterID: s.opts.clusterID,
			memberID:  s.opts.memberID,
		}
		pb.RegisterLeaseServer(s.grpcServer, leaseSrv)
	}

	// Register etcd Watch service.
	if s.opts.watchSvc != nil {
		watchSrv := &watchServer{
			watchSvc:  s.opts.watchSvc,
			mvccSvc:   s.opts.mvccSvc,
			clusterID: s.opts.clusterID,
			memberID:  s.opts.memberID,
			hasLeader: mvccLeaderCheck(s.opts.mvccSvc),
		}
		pb.RegisterWatchServer(s.grpcServer, watchSrv)
	}

	// Register etcd Auth service (stub - returns auth not enabled).
	pb.RegisterAuthServer(s.grpcServer, &authServer{})

	// Register etcd Cluster service.
	if s.opts.adminSvc != nil {
		clusterSrv := &clusterServer{
			adminSvc:  s.opts.adminSvc,
			clusterID: s.opts.clusterID,
			memberID:  s.opts.memberID,
			shardID:   s.opts.shardID,
		}
		pb.RegisterClusterServer(s.grpcServer, clusterSrv)
	}

	// Register etcd Maintenance service.
	s.work, s.stopWork = context.WithCancel(context.Background())
	maintenanceSrv := &maintenanceServer{
		work:      s.work,
		adminSvc:  s.opts.adminSvc,
		mvccSvc:   s.opts.mvccSvc,
		clusterID: s.opts.clusterID,
		memberID:  s.opts.memberID,
		shardID:   s.opts.shardID,
	}
	pb.RegisterMaintenanceServer(s.grpcServer, maintenanceSrv)

	served := make(chan struct{})
	s.served = served
	gs := s.grpcServer
	go func() {
		defer close(served)
		if err := gs.Serve(lis); err != nil {
			s.logger.Error("etcd server error", "database", s.dbName, "error", err)
		}
	}()

	s.logger.Info("etcd server started", "database", s.dbName, "addr", s.Addr())
	return nil
}

// admissionChains returns the interceptors every RPC passes through: the
// client-address limiter first (go-qrdb#1197), so a refused caller is never
// authenticated, then the request authorizer.
func (s *Server) admissionChains() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return grpcapi.ChainUnaryServerInterceptors(grpcapi.ClientLimitUnaryInterceptor(s.opts.clientLimit), s.unaryAuthorize),
		grpcapi.ChainStreamServerInterceptors(grpcapi.ClientLimitStreamInterceptor(s.opts.clientLimit), s.streamAuthorize)
}

// defaultStopGrace bounds how long Stop lets in-flight RPCs finish before it
// ends them. A Watch or LeaseKeepAlive stream never finishes on its own, so an
// unbounded GracefulStop would hang a release or a disable of the database's
// etcd listener for as long as one client keeps a stream open.
const defaultStopGrace = 5 * time.Second

// Stop shuts down the etcd gRPC server: it stops accepting, lets in-flight
// RPCs finish for up to the server's stop grace, then ends whatever is still
// open (the clients' Watch and LeaseKeepAlive streams above all). Ending an
// RPC once the grace has passed cuts unary RPCs too, a Txn included: its
// client sees the call fail, while a write already proposed to Raft still
// commits or not on its own, exactly as when a client's connection drops.
// Stop also ends the work the server's RPCs handed off (the Maintenance size
// walk), which never outlives the server.
func (s *Server) Stop() {
	if s.stopWork != nil {
		s.stopWork()
	}
	if s.grpcServer != nil {
		stopGRPCServer(s.grpcServer, s.stopGrace)
	}
	// Start serves the listener on a goroutine, so a Stop that runs before
	// that goroutine has handed it to gRPC finds no listener for
	// GracefulStop to close: the port would stay bound until Serve runs,
	// and a Start on the same address right after Stop would fail with
	// "address already in use". Closing it here frees the port before Stop
	// returns; a listener gRPC already closed reports net.ErrClosed.
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.logger.Warn("etcd listener close", "database", s.dbName, "error", err)
		}
		s.listener = nil
	}
	// A Serve that starts while Stop runs finds the server stopped and
	// closes the listener itself. The Close above then sees a listener
	// already closing and returns at once, before the Serve goroutine's
	// close of the socket has finished, so the address could still be
	// bound when Stop returned. Waiting for Serve to return waits for
	// that close: Serve returns only after every socket it holds is shut.
	if s.served != nil {
		<-s.served
	}
	s.logger.Info("etcd server stopped", "database", s.dbName)
}

// stopGRPCServer gracefully stops gs, and forcibly once grace has passed:
// Stop closes every connection, which ends every stream GracefulStop waits
// on, so the graceful stop returns too.
func stopGRPCServer(gs *grpc.Server, grace time.Duration) {
	done := make(chan struct{})
	go func() {
		gs.GracefulStop()
		close(done)
	}()
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		gs.Stop()
		<-done
	}
}

// Addr returns the listener address, or the configured address if
// the server has not yet started.
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}
