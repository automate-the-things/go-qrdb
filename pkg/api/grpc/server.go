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

// Package grpc provides the gRPC server for the QRDB distributed key-value
// database. It delegates all operations to the service layer through
// KVService and AdminService interfaces, with optional MVCC, Transaction,
// Batch, Watch, Lease, Index, TimeSeries, Vector, and Database services.
package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/api/connlimit"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/clientlimit"
	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/l4relay"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// DefaultMaxMessageBytes is the gRPC message size cap applied when no
// WithMaxMessageBytes option is given. It is the same pre-auth cap every
// other transport applies by default (config.DefaultTransportMaxMessageBytes);
// gRPC-go enforces it at message decode time, before any unary or stream
// interceptor runs, so it bounds what an unauthenticated TLS peer can force
// this server to allocate (go-qrdb#576). A caller with a larger payload
// (bulk import) uses the chunked import session API instead of a single
// oversized message. This is applied to both the TCP gRPC server (this
// package) and the Unix domain socket server, which shares this server's
// QRDBServiceServer implementation.
const DefaultMaxMessageBytes = 4 << 20

// ResolveMaxMessageBytes returns n if positive, else DefaultMaxMessageBytes,
// so a server built without WithMaxMessageBytes still carries the
// production cap rather than gRPC-go's own (unrelated) default. Exported
// so the Unix domain socket server -- which shares this cap but builds its
// own *grpc.Server -- resolves it identically rather than duplicating the
// rule.
func ResolveMaxMessageBytes(n int) int {
	if n <= 0 {
		return DefaultMaxMessageBytes
	}
	return n
}

// DefaultMaxConcurrentStreams bounds the number of simultaneously active
// RPCs grpc-go admits on a single HTTP/2 connection. Stream creation (HEADERS
// frames) happens in the HTTP/2 transport before any unary/stream
// interceptor runs, so an unauthenticated peer that can open a connection
// can otherwise open an unbounded number of concurrent streams on it. The
// bound is generous for a legitimate multiplexing client and still finite.
const DefaultMaxConcurrentStreams = uint32(1000)

// DefaultKeepaliveMinTime is the minimum interval a client is permitted to
// send keepalive pings on an otherwise idle connection (no active RPCs)
// before grpc-go's keepalive enforcement policy closes the connection with
// ENHANCE_YOUR_CALM. It bounds a ping-flood that would otherwise cost the
// server a goroutine wakeup per ping with no rate limit of its own.
const DefaultKeepaliveMinTime = 5 * time.Second

// Server is the gRPC server for QRDB. It registers the QRDBService with
// recovery and logging interceptors for both unary and streaming RPCs.
type Server struct {
	kvSvc             service.KVServicer
	adminSvc          service.AdminServicer
	mvccSvc           service.MVCCKVServicer
	txSvc             service.TransactionServicer
	batchSvc          service.BatchServicer
	watchSvc          service.WatchServicer
	leaseSvc          lease.LeaseServicer
	lockSvc           service.LockServicer
	indexSvc          index.IndexServicer
	tsSvc             timeseries.TimeSeriesServicer
	vectorSvc         service.VectorServicer
	logSvc            service.LogService
	embeddingSvc      service.EmbeddingServicer
	ragSvc            service.RAGServicer
	databaseSvc       service.DatabaseServicer
	barrierSvc        service.BarrierServicer
	encMigrator       service.EncryptionMigrator
	pinBackend        pin.PINBackend
	ceremonySvc       service.CeremonyServicer
	ceremonyCA        ceremony.CeremonyCA
	credentialSvc     service.CredentialServicer
	dekSvc            service.DEKServicer
	policySvc         service.PolicyServicer
	tenantSvc         tenant.TenantServicer
	volumeSvc         volume.Service
	userSvc           user.UserServicer
	roleSvc           role.RoleServicer
	groupSvc          group.GroupServicer
	certProv          cert.CertProvider
	certEnroll        service.CertEnrollmentServicer
	invitationSvc     service.InvitationServicer
	registrationSvc   service.RegistrationServicer
	enrollment        *enrollpolicy.Service
	onboarding        service.TenantOnboardingServicer
	placementPolicies placementpolicy.Servicer
	collectionSvc     service.CollectionServicer
	backupSvc         service.BackupServicer
	rebalanceSvc      service.RebalanceServicer
	authFactorSvc     service.AuthFactorServicer
	userAuthFactorSvc service.UserAuthFactorServicer
	sqlSvc            service.SQLServicer
	authMW            *authmw.AuthMiddleware
	auditLogger       audit.AuditLogger
	replicatedAudit   *service.OptInAuditLogger

	// soGate is the SO dual-factor gate; nil leaves it off. See WithSOGate.
	soGate *authmw.SOGate
	addr   string
	server *grpc.Server
	// serving is server while it serves, for ServeHTTP, which net/http
	// calls from other goroutines than Start's and Stop's.
	serving  atomic.Pointer[grpc.Server]
	listener net.Listener
	// links hands the sessions of link streams to server while it serves;
	// ServeLinkSession is called from other goroutines too.
	links atomic.Pointer[linkListener]
	// served is closed when the Serve goroutines Start began have returned;
	// Stop waits for it.
	served chan struct{}
	tls    *tls.Config
	tlsErr error

	// registry, when set, resolves data-plane services per (tenant, database)
	// scope. When nil the singleton service fields are used.
	registry service.Registry

	// sealedWindowProbe controls the sealed-window interceptors. When
	// set and IsSealed() returns true, every method whose fully-qualified
	// method path is not on SealedWindowAllowlist is rejected with
	// codes.Unavailable. When nil the interceptors are not installed.
	sealedWindowProbe sealedWindowProbe

	// sealedWindowListener is the boot-time sealed-window listener's probe,
	// and selects that listener's interceptors. Nil for a regular listener.
	sealedWindowListener sealedwindow.ListenerProbe

	// sealedWindowDispatch, on a regular listener, sends every call that
	// arrives while it reports the node barrier sealed down the boot-time
	// listener's chain. Nil installs no dispatch.
	sealedWindowDispatch sealedwindow.ListenerProbe

	// peerChainVerifier verifies a client certificate this listener's TLS
	// configuration accepted without building a chain (the client trust
	// pool's widened handshake). Nil falls back to authMW's.
	peerChainVerifier auth.IssuerVerifier

	// awaitingAdminCredentialProbe controls the awaiting-admin-credential
	// gate (go-qrdb#548 review item 3). While it reports true, only
	// ceremony status and ceremony-initialize are served -- routed
	// directly to the RPC handler, bypassing every other interceptor
	// including auth, since there is no bound identity to authenticate as
	// -- and every other method is refused with
	// *middleware.AwaitingAdminCredentialError. When nil the gate is not
	// installed.
	awaitingAdminCredentialProbe awaitingAdminCredentialProbe

	// modules holds capability modules whose gRPC services are attached
	// to the *grpc.Server at construction. Set via WithServiceModules by
	// the server orchestrator.
	modules []apimodule.ServiceModule

	// peerStanding tracks this listener's connections by peer; nil tracks
	// nothing. See WithPeerStanding.
	peerStanding *peerstanding.Registry

	// preboundListener is a listener the embedder bound and handed over
	// (WithListener, go-qrdb#374). When set, Start serves on it instead of
	// binding addr. The server owns it from Start on.
	preboundListener net.Listener

	// maxConcurrentStreams is the server's configured per-connection stream
	// cap. Zero means DefaultMaxConcurrentStreams; see
	// WithMaxConcurrentStreams.
	maxConcurrentStreams uint32

	// replicaForwarding, when set, makes the listener forward what it
	// refuses as a non-replica (WithReplicaForwarding); forwarder is built
	// from it at Start and closed at Stop.
	replicaForwarding *replicaforward.Config
	forwarder         *ReplicaForwarder

	// maxMessageBytes bounds a single gRPC message this server accepts or
	// produces. Zero or negative resolves to DefaultMaxMessageBytes. See
	// WithMaxMessageBytes.
	maxMessageBytes int

	// maxConnsPerPeer bounds the number of concurrent TCP connections a
	// single remote IP may hold open against this server's listener.
	// Zero means unlimited (connlimit.New's convention); the orchestrator
	// resolves the configured default before calling WithMaxConnsPerPeer,
	// so this field only sees "the caller's actual choice."
	maxConnsPerPeer int

	// clientLimit admits each request by client address before anything
	// else runs on its behalf (go-qrdb#1197); nil admits every request.
	clientLimit *clientlimit.Limiter

	// l4Relay relays clients' connections to other nodes and hands this server
	// the ones they relay to it (WithL4Relay). Nil relays nothing.
	l4Relay *l4relay.Server
	// l4Relayed accepts the connections other nodes relayed here, and endL4
	// closes the ones this server relays. Start sets both; nil without l4Relay.
	l4Relayed net.Listener
	endL4     context.CancelFunc
}

// ServerOption configures optional Server dependencies.
type ServerOption func(*Server)

// WithListener makes Start serve gRPC on ln instead of binding the server's
// address. The caller binds it — typically on port 0, reading the
// kernel-assigned port back from ln.Addr() — and hands it over, so the port
// is never released between reservation and serving (go-qrdb#374). ln must be
// a plain TCP listener: the server applies its own TLS credentials. The
// server owns ln from Start on and closes it in Stop.
func WithListener(ln net.Listener) ServerOption {
	return func(s *Server) { s.preboundListener = ln }
}

// WithTLS configures the gRPC server with TLS credentials.
//
// cfg is cloned — the caller's copy is never mutated or retained — and its
// MinVersion is enforced: unset defaults to tls.VersionTLS13; an explicit
// value below TLS 1.3 fails Start with a typed *WeakTLSVersionError instead
// of silently negotiating a weaker handshake. A nil cfg leaves TLS
// unconfigured; because the gRPC transport is TLS-only, Start then fails
// closed with a *TLSNotConfiguredError rather than serve plaintext. The
// orchestrator (pkg/server) auto-provisions a certificate from the node's
// CeremonyCA so this is transparent for every normal deployment shape.
//
// The floor is applied through clienttrust.ReassertListenerTLS rather than
// a bare clone-and-mutate: when cfg already carries a GetConfigForClient
// hook (installed by a shared *clienttrust.Pool across every client-facing
// listener, to trust every tenant's Key B CA), a bare clone's MinVersion
// change is lost on any connection that takes the hook's dynamic path --
// tls.Config.Clone() copies the hook's closure, not its effect. Measured as
// a TLS 1.2 downgrade on exactly that path (go-qrdb#560 review, B2-3).
func WithTLS(cfg *tls.Config) ServerOption {
	return func(s *Server) {
		if cfg == nil {
			return
		}
		if cfg.MinVersion != 0 && cfg.MinVersion < tls.VersionTLS13 {
			s.tlsErr = &WeakTLSVersionError{MinVersion: cfg.MinVersion}
			return
		}
		s.tls = clienttrust.ReassertListenerTLS(cfg, func(c *tls.Config) {
			if c.MinVersion < tls.VersionTLS13 {
				c.MinVersion = tls.VersionTLS13
			}
		})
	}
}

// WithMaxConcurrentStreams overrides DefaultMaxConcurrentStreams, the number
// of simultaneously active RPCs grpc-go admits on one HTTP/2 connection.
func WithMaxConcurrentStreams(n uint32) ServerOption {
	return func(s *Server) {
		s.maxConcurrentStreams = n
	}
}

// WithMaxMessageBytes bounds a single gRPC message this server accepts or
// produces. n <= 0 resolves to DefaultMaxMessageBytes at Start; there is
// no way to request an unbounded message.
func WithMaxMessageBytes(n int) ServerOption {
	return func(s *Server) { s.maxMessageBytes = n }
}

// WithMaxConnsPerPeer bounds the number of concurrent TCP connections a
// single remote IP may hold open against this server's listener. n <= 0
// means unlimited. Start applies the bound to a WithListener-provided
// listener too, so the caller does not wrap that one itself.
func WithMaxConnsPerPeer(n int) ServerOption {
	return func(s *Server) { s.maxConnsPerPeer = n }
}

// WithClientLimiter admits every call by client address through l before
// any other interceptor -- authentication included -- runs (go-qrdb#1197).
// Every transport of one server shares the same Limiter, so an address has
// one budget whichever protocol it uses. Nil, the default, applies no limit.
func WithClientLimiter(l *clientlimit.Limiter) ServerOption {
	return func(s *Server) { s.clientLimit = l }
}

// WithMVCC configures the gRPC server with an MVCC key-value service.
func WithMVCC(svc service.MVCCKVServicer) ServerOption {
	return func(s *Server) {
		s.mvccSvc = svc
	}
}

// WithTransaction configures the gRPC server with a transaction service.
func WithTransaction(svc service.TransactionServicer) ServerOption {
	return func(s *Server) {
		s.txSvc = svc
	}
}

// WithBatch configures the gRPC server with a batch service.
func WithBatch(svc service.BatchServicer) ServerOption {
	return func(s *Server) {
		s.batchSvc = svc
	}
}

// WithWatch configures the gRPC server with a watch service.
func WithWatch(svc service.WatchServicer) ServerOption {
	return func(s *Server) {
		s.watchSvc = svc
	}
}

// WithLease configures the gRPC server with a lease service.
func WithLease(svc lease.LeaseServicer) ServerOption {
	return func(s *Server) {
		s.leaseSvc = svc
	}
}

// WithLock configures the gRPC server with a distributed lock service.
//
// This is the REGISTRY-LESS fallback, not the primary path. When a
// service.Registry is configured the lock servicer is resolved per
// (tenant, database) and this singleton is never consulted: a lock key
// carries no tenant segment, so a process-wide servicer built over the raw
// engines gives every tenant the same lock (go-qrdb#455).
func WithLock(svc service.LockServicer) ServerOption {
	return func(s *Server) {
		s.lockSvc = svc
	}
}

// WithIndex configures the gRPC server with an index service.
func WithIndex(svc index.IndexServicer) ServerOption {
	return func(s *Server) {
		s.indexSvc = svc
	}
}

// WithTimeSeries configures the gRPC server with a time-series service.
func WithTimeSeries(svc timeseries.TimeSeriesServicer) ServerOption {
	return func(s *Server) {
		s.tsSvc = svc
	}
}

// WithVector configures the gRPC server with a vector service.
func WithVector(svc service.VectorServicer) ServerOption {
	return func(s *Server) {
		s.vectorSvc = svc
	}
}

// WithLogService configures the gRPC server with the verifiable-log service.
func WithLogService(svc service.LogService) ServerOption {
	return func(s *Server) {
		s.logSvc = svc
	}
}

// WithEmbedding configures the gRPC server with an embedding service.
func WithEmbedding(svc service.EmbeddingServicer) ServerOption {
	return func(s *Server) { s.embeddingSvc = svc }
}

// WithRAGService configures the gRPC server with a RAG service.
func WithRAGService(svc service.RAGServicer) ServerOption {
	return func(s *Server) { s.ragSvc = svc }
}

// WithDatabaseService configures the gRPC server with a database management service.
func WithDatabaseService(svc service.DatabaseServicer) ServerOption {
	return func(s *Server) {
		s.databaseSvc = svc
	}
}

// WithBarrierService configures the gRPC server with a barrier management service.
func WithBarrierService(svc service.BarrierServicer) ServerOption {
	return func(s *Server) { s.barrierSvc = svc }
}

// WithEncryptionMigrator configures the enable-encryption migrator.
func WithEncryptionMigrator(m service.EncryptionMigrator) ServerOption {
	return func(s *Server) { s.encMigrator = m }
}

// WithSQLService configures the gRPC server with a SQL query service for
// ad-hoc SQL execution against a named database.
func WithSQLService(svc service.SQLServicer) ServerOption {
	return func(s *Server) { s.sqlSvc = svc }
}

// WithPINBackend configures the gRPC server with the canonical
// pin.PINBackend that verifies the SO PIN on SO-PIN-gated barrier
// operations and provisions PINs supplied at initialization. Without one
// every SO-PIN-gated operation, and every request carrying a PIN to
// provision, is refused: PIN checks fail closed.
//
// The backend is decorated with the SO PIN lockout (pin.NewLockoutBackend,
// idempotent: a backend the composer already decorated keeps its one set of
// counters), so a raw backend handed straight to this transport is still
// throttled.
func WithPINBackend(backend pin.PINBackend) ServerOption {
	backend = pin.NewLockoutBackend(backend)
	return func(s *Server) { s.pinBackend = backend }
}

// WithCeremonyService configures the gRPC server with a ceremony management service.
func WithCeremonyService(svc service.CeremonyServicer) ServerOption {
	return func(s *Server) { s.ceremonySvc = svc }
}

// WithCeremonyCA sets the CeremonyCA used by the ceremony initialization
// handler to issue the TLS and SO certificates. The CA cannot be serialized
// over the wire, so it must be injected at server creation time and is held
// as a server-side reference, mirroring the REST and MCP transports. When
// unset, CeremonyInitialize fails closed with a *CeremonyCANotConfiguredError
// instead of dereferencing a nil CA.
func WithCeremonyCA(ca ceremony.CeremonyCA) ServerOption {
	return func(s *Server) { s.ceremonyCA = ca }
}

// WithCredentialService configures the gRPC server with a credential management service.
func WithCredentialService(svc service.CredentialServicer) ServerOption {
	return func(s *Server) { s.credentialSvc = svc }
}

// WithDEKService configures the gRPC server with the tenant DEK keyring
// service. Without it the TenantDEK* RPCs answer Unimplemented.
func WithDEKService(svc service.DEKServicer) ServerOption {
	return func(s *Server) { s.dekSvc = svc }
}

// WithPolicyService attaches the ABAC policy service backing the *ABACPolic*
// RPCs. Without it they answer Unimplemented.
func WithPolicyService(svc service.PolicyServicer) ServerOption {
	return func(s *Server) { s.policySvc = svc }
}

// WithAuditLogger configures the gRPC server with an audit logger, which
// enables the AuditService (compliance-grade audit event queries). When nil
// the audit gRPC service is not registered.
func WithAuditLogger(l audit.AuditLogger) ServerOption {
	return func(s *Server) { s.auditLogger = l }
}

// WithReplicatedAuditLogger configures the gRPC server with the
// cluster-wide, per-tenant-opt-in replicated audit sink
// (docs/audit/architecture.md#cluster-wide-replicated-trail), enabling
// AuditService.Query's replicated=true branch and VerifyReplicatedChain.
func WithReplicatedAuditLogger(l *service.OptInAuditLogger) ServerOption {
	return func(s *Server) { s.replicatedAudit = l }
}

// WithUserService configures the gRPC server with a user management service.
func WithUserService(svc user.UserServicer) ServerOption {
	return func(s *Server) { s.userSvc = svc }
}

// WithRoleService configures the gRPC server with a role management service.
func WithRoleService(svc role.RoleServicer) ServerOption {
	return func(s *Server) { s.roleSvc = svc }
}

// WithGroupService sets the IAM group store.
func WithGroupService(svc group.GroupServicer) ServerOption {
	return func(s *Server) { s.groupSvc = svc }
}

// WithSOGate installs the SO dual-factor gate (authmw.SOGate) on every RPC
// whose permission is in authmw.SOPermissions, after authentication: the
// caller must hold the SO role and present the SO PIN in the "x-qrdb-so-pin" metadata
// entry over TLS. It is the same gate the REST transport applies, built by the
// orchestrator when auth.so_dual_factor is on; nil leaves it off.
func WithSOGate(gate *authmw.SOGate) ServerOption {
	return func(s *Server) { s.soGate = gate }
}

// WithCertProvider configures the gRPC server with a certificate provider.
func WithCertProvider(svc cert.CertProvider) ServerOption {
	return func(s *Server) { s.certProv = svc }
}

// WithCertEnrollment configures the certificate issue/enrol and trust-anchor
// service behind IssueCert, EnrollCert and TrustAnchor*.
func WithCertEnrollment(svc service.CertEnrollmentServicer) ServerOption {
	return func(s *Server) { s.certEnroll = svc }
}

// WithInvitations configures the invitation self-enrolment service behind
// InviteUser and the PUBLIC RedeemInvitation.
func WithInvitations(svc service.InvitationServicer) ServerOption {
	return func(s *Server) { s.invitationSvc = svc }
}

// WithTenantEnrollment configures the service behind the reads and changes of
// a tenant's enrollment settings (enrollment.ek_required).
func WithTenantEnrollment(svc *enrollpolicy.Service) ServerOption {
	return func(s *Server) { s.enrollment = svc }
}

// WithRegistration configures the account registration service: the
// public Register verb and the node default TenantGetRegistration reports.
func WithRegistration(svc service.RegistrationServicer) ServerOption {
	return func(s *Server) { s.registrationSvc = svc }
}

// WithTenantOnboarding configures the service behind TenantCreate.
func WithTenantOnboarding(svc service.TenantOnboardingServicer) ServerOption {
	return func(s *Server) { s.onboarding = svc }
}

// WithPlacementPolicies configures the service behind
// SetTenantPlacementPolicy and GetTenantPlacementPolicy.
func WithPlacementPolicies(svc placementpolicy.Servicer) ServerOption {
	return func(s *Server) { s.placementPolicies = svc }
}

// WithCollectionService configures the gRPC server with a collection service.
func WithCollectionService(svc service.CollectionServicer) ServerOption {
	return func(s *Server) { s.collectionSvc = svc }
}

// WithTenantService configures the gRPC server with a tenant management service.
func WithTenantService(svc tenant.TenantServicer) ServerOption {
	return func(s *Server) { s.tenantSvc = svc }
}

// WithVolumeService configures the gRPC server with the volume pool
// management surface (docs/volume-pools/api.md).
func WithVolumeService(svc volume.Service) ServerOption {
	return func(s *Server) { s.volumeSvc = svc }
}

// WithBackupService configures the gRPC server with a backup management service.
func WithBackupService(svc service.BackupServicer) ServerOption {
	return func(s *Server) { s.backupSvc = svc }
}

// WithRebalanceService configures the gRPC server with a cluster rebalance service.
func WithRebalanceService(svc service.RebalanceServicer) ServerOption {
	return func(s *Server) { s.rebalanceSvc = svc }
}

// WithAuthFactorService configures the gRPC server with an auth factor service
// for custodian enrollment, challenge, and verification.
func WithAuthFactorService(svc service.AuthFactorServicer) ServerOption {
	return func(s *Server) { s.authFactorSvc = svc }
}

// WithUserAuthFactorService configures the gRPC server with the user-side
// auth factor service (M14) used for the 1-to-many user-factor model.
func WithUserAuthFactorService(svc service.UserAuthFactorServicer) ServerOption {
	return func(s *Server) { s.userAuthFactorSvc = svc }
}

// WithAuthMiddleware configures the gRPC server with authentication and
// authorization middleware for unary and streaming interceptors.
func WithAuthMiddleware(mw *authmw.AuthMiddleware) ServerOption {
	return func(s *Server) { s.authMW = mw }
}

// WithSealedWindowProbe installs the sealed-window unary and streaming
// interceptors backed by the supplied probe. While probe.IsSealed()
// returns true, every method whose fully-qualified method path is not on
// SealedWindowAllowlist is rejected with SealedError; a
// sealedwindow.StateProbe reporting the seal state unconfirmed is refused
// instead with codes.Unavailable and ErrorInfo reason SEAL_STATE_UNCONFIRMED.
// Once unsealed the interceptors are passthrough;
// on re-seal they engage again.
//
// The interceptors are appended to the chain after auth, so an
// allowlisted method is still authenticated and authorized when an auth
// middleware is installed. The allowlist is anonymous only on the boot-time
// sealed-window listener's chain: that listener (see
// WithSealedWindowListener), and a regular listener's calls while the node
// barrier is sealed (see WithSealedWindowDispatch).
func WithSealedWindowProbe(probe sealedWindowProbe) ServerOption {
	return func(s *Server) {
		s.sealedWindowProbe = probe
		s.sealedWindowListener = nil
	}
}

// WithSealedWindowListener installs the boot-time sealed-window listener's
// interceptors (SealedWindowListenerUnaryInterceptor and
// SealedWindowListenerStreamInterceptor) backed by probe: the allowlist
// while the barrier is sealed, and codes.Unavailable for every method once
// it is unsealed, sampled per call. It replaces WithSealedWindowProbe; the
// last of the two applied wins.
func WithSealedWindowListener(probe sealedwindow.ListenerProbe) ServerOption {
	return func(s *Server) {
		probe = sealedwindow.OrFailClosed(probe)
		s.sealedWindowProbe = probe
		s.sealedWindowListener = probe
	}
}

// WithSealedWindowDispatch makes a regular listener behave, while probe
// reports the node barrier sealed, exactly as the boot-time sealed-window
// listener does: each such call runs the chain WithSealedWindowListener
// builds -- the allowlist, served with no authentication and so no user-store
// lookup, and codes.Unavailable for everything else -- instead of the
// listener's own. Calls that arrive while it reports the barrier unsealed run
// the regular chain unchanged. Build probe with
// server.NewSealedWindowListenerProbe over the bare node barrier, not the
// cluster-seal probe: a node a cluster seal holds keeps its barrier unsealed
// and its authenticated cluster-unseal verb.
func WithSealedWindowDispatch(probe sealedwindow.ListenerProbe) ServerOption {
	return func(s *Server) {
		s.sealedWindowDispatch = probe
	}
}

// WithPeerChainVerifier sets the verifier that resolves the caller's client
// certificate when this listener's TLS configuration accepted it without
// building a chain: the client trust pool the configuration is wired to. The
// listener binds it, with the peer's TLS state, to every call before
// admission, so a share claim binds only a verified certificate on the
// authenticated chain and in the sealed window alike. Unset, the listener
// uses its AuthMiddleware's issuer verifier.
func WithPeerChainVerifier(v auth.IssuerVerifier) ServerOption {
	return func(s *Server) {
		s.peerChainVerifier = v
	}
}

// WithAwaitingAdminCredentialProbe installs the awaiting-admin-credential
// gate (go-qrdb#548 review item 3). See AwaitingAdminCredentialUnaryInterceptor
// for its admission rule.
func WithAwaitingAdminCredentialProbe(probe awaitingAdminCredentialProbe) ServerOption {
	return func(s *Server) { s.awaitingAdminCredentialProbe = probe }
}

// WithServiceRegistry configures the gRPC server with a per-(tenant, database)
// service registry. When set, every data-plane RPC resolves its servicer from
// the registry using the authenticated tenant and the x-qrdb-database metadata
// value (defaulting to the system database). When nil the server uses the
// singleton service fields, preserving single-database and embedded behaviour.
func WithServiceRegistry(reg service.Registry) ServerOption {
	return func(s *Server) { s.registry = reg }
}

// WithKVService configures the gRPC server with a KV service. This is an
// alternative to passing kvSvc as a positional parameter and is useful when
// constructing a server that handles only barrier, cert, or auth services.
func WithKVService(svc service.KVServicer) ServerOption {
	return func(s *Server) { s.kvSvc = svc }
}

// WithAdminService configures the gRPC server with an admin service. This is
// an alternative to passing adminSvc as a positional parameter and is useful
// when constructing a server without a KV engine.
func WithAdminService(svc service.AdminServicer) ServerOption {
	return func(s *Server) { s.adminSvc = svc }
}

// WithPeerStanding tracks every connection that presents a client certificate
// in r, so that r.Close ends the open connections of one peer. A nil r tracks
// nothing.
func WithPeerStanding(r *peerstanding.Registry) ServerOption {
	return func(s *Server) { s.peerStanding = r }
}

// WithL4Relay makes the server relay the connections relay's Decider sends to
// other nodes, unterminated, and serve the ones other nodes relay to it. The
// tunnels arrive at the REST listener that has the same relay. A nil relay
// changes nothing.
func WithL4Relay(relay *l4relay.Server) ServerOption {
	return func(s *Server) { s.l4Relay = relay }
}

// WithServiceModules registers capability modules whose gRPC services are
// attached to the server at construction.
func WithServiceModules(mods []apimodule.ServiceModule) ServerOption {
	return func(s *Server) { s.modules = mods }
}

// NewServer creates a new gRPC server that listens on the given address
// and delegates to the provided service implementations. kvSvc and adminSvc
// may be nil when only non-KV services (barrier, cert, auth) are needed;
// their RPC handlers return codes.Unimplemented when the service is nil.
func NewServer(kvSvc service.KVServicer, adminSvc service.AdminServicer, addr string, opts ...ServerOption) *Server {
	s := &Server{
		kvSvc:    kvSvc,
		adminSvc: adminSvc,
		addr:     addr,
	}

	for _, opt := range opts {
		opt(s)
	}

	return s
}

// Start begins listening and serving gRPC requests. It creates a TCP
// listener, registers the QRDBService, and starts serving in the
// background. The method returns after the listener is bound.
func (s *Server) Start() error {
	// A WithTLS config with an explicitly weak MinVersion was rejected at
	// option-application time; surface it now.
	if s.tlsErr != nil {
		s.closePrebound()
		return s.tlsErr
	}
	// The gRPC transport is TLS-only: the mTLS client certificate is the
	// identity the auth middleware authenticates against, so an absent TLS
	// config would silently strip RBAC and identity checks. Fail closed rather
	// than bind a plaintext listener. The orchestrator (pkg/server)
	// auto-provisions a certificate from the node's CeremonyCA, so a normal
	// deployment never reaches here.
	if s.tls == nil {
		s.closePrebound()
		return &TLSNotConfiguredError{}
	}

	ln := s.preboundListener
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", s.addr); err != nil {
			return &StartError{Addr: s.addr, Err: err}
		}
	}
	// Per-peer connection cap: without it, a single remote IP can open
	// unlimited concurrent TCP connections against this listener, each
	// good for DefaultMaxMessageBytes of allocation before gRPC has
	// authenticated anything on it (go-qrdb#576).
	if s.maxConnsPerPeer > 0 {
		ln = connlimit.New(ln, s.maxConnsPerPeer)
	}
	s.listener = ln

	// Feed module-declared public gRPC methods into the auth middleware
	// before building the interceptor chain below: a module implementing
	// apimodule.GRPCPublicMethodLister declares RPCs that must be reachable
	// without authentication (e.g. a legacy unauthenticated health/version
	// endpoint), symmetric with HTTPRegistrar.HandlePublic on REST. The
	// interceptor closures read the registration through s.authMW at
	// request time, so populating it here (before Serve is called below)
	// is sufficient even though module RegisterGRPC calls happen later.
	if s.authMW != nil {
		for _, m := range s.modules {
			lister, ok := m.(apimodule.GRPCPublicMethodLister)
			if !ok {
				continue
			}
			if err := s.authMW.RegisterPublicGRPCMethods(lister.PublicGRPCMethods()); err != nil {
				_ = ln.Close()
				s.listener = nil
				return err
			}
		}
		// The built-in no-login RPCs (Health, RedeemInvitation) are the ones
		// publicverbs.Table names, exactly as REST and QUIC register theirs
		// from the same table. A health probe holds no credential, and an
		// invited user holds none yet: the token from InviteUser is the
		// authority.
		if err := s.authMW.RegisterPublicGRPCMethods(publicverbs.GRPCFullMethods(pb.QRDBService_ServiceDesc.ServiceName)); err != nil {
			_ = ln.Close()
			s.listener = nil
			return err
		}
	}

	if s.replicaForwarding != nil {
		s.forwarder = NewReplicaForwarder(*s.replicaForwarding, s.tls)
	}
	unaryChain, streamChain := s.admissionChains()
	maxStreams := s.maxConcurrentStreams
	if maxStreams == 0 {
		maxStreams = DefaultMaxConcurrentStreams
	}
	maxMsgBytes := ResolveMaxMessageBytes(s.maxMessageBytes)
	serverOpts := []grpc.ServerOption{
		grpc.UnaryInterceptor(unaryChain),
		grpc.StreamInterceptor(streamChain),
		// MaxRecvMsgSize only: the pre-auth exposure go-qrdb#576 closes is an
		// unauthenticated peer forcing an allocation on the RECEIVE side,
		// before anything has checked who is asking. A response this server
		// itself chooses to send (a `kv range`/`scan` whose matches exceed
		// 4 MiB) is under no such threat model -- the server decided its own
		// size -- so it is deliberately NOT capped here. grpc-go's
		// MaxSendMsgSize default (effectively unbounded, math.MaxInt32) is
		// the server-side default, same as leaving it unset entirely.
		grpc.MaxRecvMsgSize(maxMsgBytes),
		grpc.MaxConcurrentStreams(maxStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             DefaultKeepaliveMinTime,
			PermitWithoutStream: false,
		}),
	}

	// TLS credentials, unconditionally: Start returned TLSNotConfiguredError
	// above when s.tls is nil, so this server never serves plaintext and there
	// is no plaintext connection for an observer to miss. Connections are
	// reported to observing modules through the credentials, never by wrapping
	// the listener: grpc-go sets TCP_USER_TIMEOUT only on the *net.TCPConn it
	// accepts.
	own := credentials.NewTLS(s.tls)
	if s.l4Relay != nil {
		// Beneath the observers, which then see every accepted connection. One
		// that is relayed is reported closed when this server gives it up.
		target := string(apimodule.TransportGRPC)
		var ctx context.Context
		ctx, s.endL4 = context.WithCancel(context.Background())
		own = s.l4Relay.Credentials(ctx, own, target, s.tls)
		s.l4Relayed = s.l4Relay.Relayed(target)
		if s.maxConnsPerPeer > 0 {
			s.l4Relayed = connlimit.New(s.l4Relayed, s.maxConnsPerPeer)
		}
	}
	// A session on a link stream takes the same path with the configuration
	// linkTLSConfig derives, and is admitted by its authorizer last. It is
	// never relayed: the choice is made above the relay.
	links := newLinkListener(ln.Addr(), s.tls, s.chainVerifier(), s.maxConnsPerPeer)
	var creds credentials.TransportCredentials = &linkTLSCredentials{
		TransportCredentials: own,
		link:                 credentials.NewTLS(links.tls),
	}
	creds = apimodule.ConnObserversOf(s.modules).Credentials(creds, apimodule.TransportGRPC)
	creds = &linkAdmission{TransportCredentials: s.peerStanding.Credentials(creds), verifier: links.verifier}
	serverOpts = append(serverOpts, grpc.Creds(creds))

	s.server = grpc.NewServer(serverOpts...)

	// Register the QRDB gRPC service.
	svc := &qrdbServiceServer{
		kvSvc:             s.kvSvc,
		adminSvc:          s.adminSvc,
		mvccSvc:           s.mvccSvc,
		txSvc:             s.txSvc,
		batchSvc:          s.batchSvc,
		watchSvc:          s.watchSvc,
		leaseSvc:          s.leaseSvc,
		lockSvc:           s.lockSvc,
		indexSvc:          s.indexSvc,
		tsSvc:             s.tsSvc,
		vectorSvc:         s.vectorSvc,
		logSvc:            s.logSvc,
		embeddingSvc:      s.embeddingSvc,
		ragSvc:            s.ragSvc,
		databaseSvc:       s.databaseSvc,
		barrierSvc:        s.barrierSvc,
		encMigrator:       s.encMigrator,
		pinBackend:        s.pinBackend,
		ceremonySvc:       s.ceremonySvc,
		ceremonyCA:        s.ceremonyCA,
		credentialSvc:     s.credentialSvc,
		dekSvc:            s.dekSvc,
		policySvc:         s.policySvc,
		tenantSvc:         s.tenantSvc,
		volumeSvc:         s.volumeSvc,
		userSvc:           s.userSvc,
		userAuthFactorSvc: s.userAuthFactorSvc,
		roleSvc:           s.roleSvc,
		groupSvc:          s.groupSvc,
		certProv:          s.certProv,
		certEnroll:        s.certEnroll,
		invitationSvc:     s.invitationSvc,
		registrationSvc:   s.registrationSvc,
		enrollment:        s.enrollment,
		onboarding:        s.onboarding,
		placementPolicies: s.placementPolicies,
		collectionSvc:     s.collectionSvc,
		backupSvc:         s.backupSvc,
		rebalanceSvc:      s.rebalanceSvc,
		sqlSvc:            s.sqlSvc,
		registry:          s.registry,
		authMW:            s.authMW,
		replicaForwarder:  s.forwarder,
	}
	pb.RegisterQRDBServiceServer(s.server, svc)

	// Register the auth factor service when configured.
	RegisterAuthFactorService(s.server, s.authFactorSvc)

	// Register the user-side auth factor service (M14) when configured.
	RegisterUserAuthFactorService(s.server, s.userAuthFactorSvc, s.userSvc)

	// Register the per-tenant barrier service when a tenant servicer is configured.
	RegisterTenantBarrierService(s.server, s.tenantSvc, s.authMW)

	// Register the audit query service when an audit logger is configured.
	if s.auditLogger != nil || s.replicatedAudit != nil {
		RegisterAuditService(s.server, s.auditLogger, s.replicatedAudit)
	}

	// Register capability modules' gRPC services onto the same *grpc.Server.
	// Placed last so module registrations never shadow qrdb's own services.
	for _, m := range s.modules {
		m.RegisterGRPC(s.server)
	}

	slog.Info("gRPC server started", "addr", ln.Addr().String(), "proto", "gRPC+TLS")

	s.serving.Store(s.server)
	served := make(chan struct{})
	s.served = served
	s.links.Store(links)
	srv := s.server
	listeners := []net.Listener{ln, links}
	if s.l4Relayed != nil {
		listeners = append(listeners, s.l4Relayed)
	}
	go func() {
		defer close(served)
		var wg sync.WaitGroup
		for _, l := range listeners {
			wg.Go(func() {
				if serveErr := srv.Serve(l); serveErr != nil {
					slog.Error("gRPC server error", "error", serveErr)
				}
			})
		}
		wg.Wait()
	}()

	return nil
}

// admissionChains composes the server's unary and stream interceptors.
func (s *Server) admissionChains() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	unaryChain, streamChain := s.interceptorChains(admissionPath{
		authMW:    s.authMW,
		soGate:    s.soGate,
		probe:     s.sealedWindowProbe,
		listener:  s.sealedWindowListener,
		forwarder: s.forwarder,
	})
	// The awaiting-admin-credential gate (go-qrdb#548 review item 3) must be
	// able to skip the ENTIRE chain above -- authMW included -- for the two
	// methods it allows, which grpc.ChainUnaryInterceptor's ServerOption
	// form cannot express (each interceptor only ever sees the NEXT one, not
	// the combined chain or the bare RPC handler). It is therefore composed
	// as a single grpc.UnaryInterceptor/StreamInterceptor wrapping the
	// chain's own combined form, rather than appended as a chain member.
	if s.awaitingAdminCredentialProbe != nil {
		unaryChain = AwaitingAdminCredentialUnaryInterceptor(s.awaitingAdminCredentialProbe, AwaitingAdminCredentialAllowlist, unaryChain)
		streamChain = AwaitingAdminCredentialStreamInterceptor(s.awaitingAdminCredentialProbe, AwaitingAdminCredentialAllowlist, streamChain)
	}
	// A call that arrives while the node barrier is sealed takes the
	// boot-time sealed-window listener's chain instead -- the same builder
	// with no authentication, SO gate or forwarder -- so a re-sealed node
	// serves exactly what a node that booted sealed serves.
	if s.sealedWindowDispatch != nil {
		sealedUnary, sealedStream := s.interceptorChains(admissionPath{
			probe:    s.sealedWindowDispatch,
			listener: s.sealedWindowDispatch,
		})
		unaryChain = SealedWindowDispatchUnaryInterceptor(s.sealedWindowDispatch, sealedUnary, unaryChain)
		streamChain = SealedWindowDispatchStreamInterceptor(s.sealedWindowDispatch, sealedStream, streamChain)
	}
	// Outermost, independent of authentication: every path above -- the
	// authenticated chain, the awaiting-admin gate and the sealed window --
	// sees the peer's TLS state and this listener's chain verifier.
	// Ahead of even that, the client-address limiter (go-qrdb#1197) refuses
	// a flooding address before any of it does work on the call's behalf.
	v := s.chainVerifier()
	return ChainUnaryServerInterceptors(ClientLimitUnaryInterceptor(s.clientLimit), authmw.PeerTLSUnaryInterceptor(v), unaryChain),
		ChainStreamServerInterceptors(ClientLimitStreamInterceptor(s.clientLimit), authmw.PeerTLSStreamInterceptor(v), streamChain)
}

// chainVerifier is the verifier the listener binds to every call:
// WithPeerChainVerifier's, else the AuthMiddleware's issuer verifier.
func (s *Server) chainVerifier() auth.IssuerVerifier {
	if s.peerChainVerifier != nil {
		return s.peerChainVerifier
	}
	return s.authMW.IssuerVerifier()
}

// admissionPath is one path a call takes through the server's interceptors:
// the authentication, SO gate, sealed-window gate and replica forwarder it
// passes. A nil field installs nothing. A regular listener's path carries its
// own; the boot-time sealed-window listener's carries only the listener gate.
type admissionPath struct {
	authMW    *authmw.AuthMiddleware
	soGate    *authmw.SOGate
	probe     sealedWindowProbe
	listener  sealedwindow.ListenerProbe
	forwarder *ReplicaForwarder
}

// interceptorChains builds the combined unary and stream interceptors of p.
// Auth interceptors are inserted after logging when configured. The
// sealed-window interceptor sits AFTER auth so non-allowlisted methods are
// rejected with codes.Unavailable before the handler runs; on the boot-time
// listener's path, which has no auth, the allowlisted methods (Barrier*,
// Ceremony*) flow through unauthenticated during the sealed window --
// possession of the unseal credential is the authorization (Vault model).
func (s *Server) interceptorChains(p admissionPath) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	unaryInterceptors := []grpc.UnaryServerInterceptor{
		// Unconditional (go-qrdb#560 review C): a node with NO AuthMiddleware
		// configured still runs the SO PIN gate on ceremony-initialize's
		// admin-credential retry, which needs a per-source identity for
		// auth.CallerPrincipal's lockout regardless of whether anything else
		// here authenticates the caller. See RemoteAddrUnaryInterceptor.
		authmw.RemoteAddrUnaryInterceptor,
		recoveryInterceptor,
		loggingInterceptor,
		DatabaseScopeUnaryInterceptor,
	}
	if p.authMW != nil {
		unaryInterceptors = append(unaryInterceptors, authmw.UnaryInterceptorOn(p.authMW, authmw.TransportGRPC, PublicMethodPolicy))
	}
	// The SO gate installs whenever there is one, auth middleware or not:
	// with nothing to authenticate the caller there is no SO to admit, so it
	// fails closed rather than being skipped.
	if p.soGate != nil {
		unaryInterceptors = append(unaryInterceptors, authmw.SOGateUnaryInterceptor(p.soGate))
	}
	if p.probe != nil {
		unaryInterceptors = append(unaryInterceptors, sealedWindowUnary(p.probe, nil, p.listener))
	}
	// Replica forwarding sits innermost: the caller is authenticated and
	// admitted here before a refusal is forwarded, and a request forwarded
	// here is marked as served by this node whether or not this listener
	// forwards itself.
	_, nodeID := forward.NodeIdentity(s.tls)
	unaryInterceptors = append(unaryInterceptors, servedByUnary(nodeID))
	if p.forwarder != nil {
		unaryInterceptors = append(unaryInterceptors, p.forwarder.UnaryInterceptor())
	}
	streamInterceptors := []grpc.StreamServerInterceptor{
		streamRecoveryInterceptor,
		streamLoggingInterceptor,
		DatabaseScopeStreamInterceptor,
	}
	if p.authMW != nil {
		streamInterceptors = append(streamInterceptors, authmw.StreamInterceptorOn(p.authMW, authmw.TransportGRPC, PublicMethodPolicy))
	}
	if p.soGate != nil {
		streamInterceptors = append(streamInterceptors, authmw.SOGateStreamInterceptor(p.soGate))
	}
	if p.probe != nil {
		streamInterceptors = append(streamInterceptors, sealedWindowStream(p.probe, nil, p.listener))
	}
	return ChainUnaryServerInterceptors(unaryInterceptors...), ChainStreamServerInterceptors(streamInterceptors...)
}

// PublicMethodPolicy is the authmw.PublicGRPCPolicy of the built-in
// operations served with no login: the rate-limit dimension
// publicverbs.Table declares for the verb (admin:health for Health), which
// AuthMiddleware.Admit charges by the caller's source address. A verb whose
// policy is empty throttles itself. The TCP gRPC and Unix chains hand it to
// their auth interceptors; a method that is not a built-in public verb is
// unknown to it.
func PublicMethodPolicy(fullMethod string) (permission.Permission, bool) {
	tail, ok := strings.CutPrefix(fullMethod, "/"+pb.QRDBService_ServiceDesc.ServiceName+"/")
	if !ok {
		return "", false
	}
	for _, v := range publicverbs.Verbs {
		if names := publicverbs.Table[v]; names.GRPC == tail {
			return names.RateLimit, true
		}
	}
	return "", false
}

// closePrebound closes a listener handed over by WithListener when Start
// refuses before serving on it: the server owns it from Start on, so a
// refusal must not leak it to a caller that has already given it up.
func (s *Server) closePrebound() {
	if s.preboundListener != nil {
		_ = s.preboundListener.Close()
	}
}

// Stop gracefully shuts down the gRPC server, allowing in-flight RPCs
// to complete.
func (s *Server) Stop() {
	if s.server == nil {
		return
	}
	s.serving.Store(nil)
	links := s.links.Swap(nil)
	s.server.GracefulStop()
	// GracefulStop closes the listeners it knows; see below for the others.
	if links != nil {
		links.close()
	}
	// Start serves the listener on a goroutine, so a Stop that runs before
	// that goroutine has registered it finds no listener for GracefulStop
	// to close, and the port would still accept after Stop (#2830). Closing it
	// here covers that; a listener already closed reports net.ErrClosed. That
	// report can come while the Serve goroutine is still closing the socket,
	// so Stop also waits for Serve to return.
	if s.listener != nil {
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			slog.Warn("gRPC listener close", "error", err)
		}
	}
	if s.l4Relayed != nil {
		if err := s.l4Relayed.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			slog.Warn("gRPC relayed listener close", "error", err)
		}
		s.endL4()
	}
	if s.served != nil {
		<-s.served
	}
	if s.forwarder != nil {
		s.forwarder.Close()
	}
	slog.Info("gRPC server stopped")
}

// Addr returns the listener address. Useful for tests that use port 0.
func (s *Server) Addr() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// recoveryInterceptor catches panics in gRPC handlers and returns an
// Internal error instead of crashing the server.
func recoveryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("grpc: panic recovered",
				"method", info.FullMethod,
				"panic", r,
				"stack", string(debug.Stack()),
			)
			err = status.Errorf(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}

// loggingInterceptor logs each gRPC call with method, duration, and any
// error code.
func loggingInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	duration := time.Since(start)

	code := codes.OK
	if err != nil {
		if st, ok := status.FromError(err); ok {
			code = st.Code()
		}
	}

	level := slog.LevelDebug
	if code != codes.OK {
		level = slog.LevelWarn
	}

	slog.Log(ctx, level, "grpc: request",
		"method", info.FullMethod,
		"code", code.String(),
		"duration", duration,
	)

	return resp, err
}

// streamRecoveryInterceptor catches panics in streaming gRPC handlers
// and returns an Internal error instead of crashing the server.
func streamRecoveryInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("grpc: stream panic recovered",
				"method", info.FullMethod,
				"panic", r,
				"stack", string(debug.Stack()),
			)
			err = status.Errorf(codes.Internal, "internal server error")
		}
	}()
	return handler(srv, ss)
}

// streamLoggingInterceptor logs each streaming gRPC call with method,
// duration, and any error code.
func streamLoggingInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	start := time.Now()
	err := handler(srv, ss)
	duration := time.Since(start)

	code := codes.OK
	if err != nil {
		if st, ok := status.FromError(err); ok {
			code = st.Code()
		}
	}

	level := slog.LevelDebug
	if code != codes.OK {
		level = slog.LevelWarn
	}

	slog.Log(ss.Context(), level, "grpc: stream",
		"method", info.FullMethod,
		"code", code.String(),
		"duration", duration,
	)

	return err
}
