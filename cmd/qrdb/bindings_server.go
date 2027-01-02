//go:build qrdb_embedded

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

package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/prometheus/common/expfmt"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	quicraftsm "github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/wiring"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/store"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

const embeddedConfigFile = "embedded.json"

func init() {
	// "pebble" and "mvcc" live in pkg/store, which pkg/statemachine cannot
	// import, so they join the registry here at program startup.
	store.RegisterStateMachines()
}

const (
	defaultShardID   uint64 = 1
	defaultReplicaID uint64 = 1
	defaultRaftAddr         = "127.0.0.1:0"
)

// EmbeddedServerBinding manages the lifecycle of an in-process qrdbd
// server. On startup it creates either a LocalBackend (for memory, file,
// or direct PebbleDB modes) or a Raft host (for distributed consensus),
// starts the service layer, and injects an SDK client backed by the
// embedded transport into the ConnectionBinding.
type EmbeddedServerBinding struct {
	logger       *sdk.ConcreteLogger
	conn         *ConnectionBinding
	sqlBinding   *SQLBinding
	mu           sync.Mutex
	running      atomic.Bool
	config       *EmbeddedConfig
	ctx          context.Context
	cancelFn     context.CancelFunc
	host         *quicraft.Host
	localBackend *backend.LocalBackend
	storage      storage.Storage // underlying storage (pebble/file/memory) that must be closed on stop
	watchHub     *watch.Hub
	svcNode      *lifecycle.Node // owns all service lifecycle (vector, db, etc.)
	// dbManager is the node's one database manager: the lifecycle node's
	// database service and the service registry's catalog and drop fence
	// both read it. Closed on stop, after the node.
	dbManager   *database.Manager
	sealBarrier *seal.StorageBarrier // owns the persistent seal store; closed on stop to release its file lock
	// auditTrail is the compliance audit trail, when EmbeddedConfig.Audit
	// enables one; closed on stop.
	auditTrail audit.AuditLogger
	registry   *DatabaseInstanceRegistry

	// lessor is the local MVCC engine's lease table, and stopLeaseExpiry
	// ends (and waits for) the sweeper that expires its leases. Both are
	// nil when the binding runs raft or the plain KV engine.
	lessor          *lease.Lessor
	stopLeaseExpiry func()

	// certKeyProviderFactory, when set via SetCertKeyProviderFactory before
	// StartEmbedded, replaces Key B's built-in per-tenant
	// cakey.SoftwareProvider entirely (the CA key provider seam). nil means
	// the built-in software provider signs every tenant's client
	// certificates, barrier-encrypted and persisted under __sys:cert_ca/. A
	// Go embedder composing this binding directly (not through the
	// Wails/cgo boundary, which cannot carry a Go interface value) injects
	// an HSM/TPM/KMS-backed factory here, resolved fresh per tenant.
	certKeyProviderFactory cakey.ProviderFactory

	// trustAnchors, when set via SetTrustAnchors before StartEmbedded,
	// replaces the built-in per-tenant trust anchor store, as
	// server.WithTrustAnchors does for the SDK node builders.
	trustAnchors trustanchor.Registry
}

// SetCertKeyProviderFactory injects the cakey.ProviderFactory that resolves
// Key B (the login CA, pkg/cert) material, one tenant at a time, for every
// embedded node this binding starts, in place of qrdb's built-in per-tenant
// cakey.SoftwareProvider. It must be called before StartEmbedded: the
// CertProvider is constructed inside lifecycle.BuildServices, which
// StartEmbedded calls directly.
func (b *EmbeddedServerBinding) SetCertKeyProviderFactory(f cakey.ProviderFactory) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.certKeyProviderFactory = f
}

// SetTrustAnchors injects the trust store holding every tenant's registered
// trust anchors for every embedded node this binding starts, in place of
// qrdb's built-in store (see server.WithTrustAnchors). It must be called
// before StartEmbedded, for the same reason as SetCertKeyProvider.
func (b *EmbeddedServerBinding) SetTrustAnchors(r trustanchor.Registry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.trustAnchors = r
}

// NewEmbeddedServerBinding creates a new EmbeddedServerBinding backed
// by the given connection binding.
func NewEmbeddedServerBinding(log *sdk.ConcreteLogger, conn *ConnectionBinding, sqlBinding *SQLBinding) *EmbeddedServerBinding {
	return &EmbeddedServerBinding{
		logger:     log,
		conn:       conn,
		sqlBinding: sqlBinding,
		registry:   NewDatabaseInstanceRegistry(log),
	}
}

// startup is called by Wails on application startup. It stores the
// Wails context for lifecycle management.
func (b *EmbeddedServerBinding) startup(ctx context.Context) {
	b.logger.Debug("EmbeddedServerBinding startup")
	b.ctx = ctx
}

// shutdown is called by Wails on application shutdown. It stops the
// embedded server if it is running.
func (b *EmbeddedServerBinding) shutdown(_ context.Context) {
	b.logger.Debug("EmbeddedServerBinding shutdown")
	if b.IsEmbedded() {
		_ = b.StopEmbedded()
	}
}

// IsEmbedded returns true when the embedded server is running.
func (b *EmbeddedServerBinding) IsEmbedded() bool {
	return b.running.Load()
}

// Registry returns the per-database instance registry.
func (b *EmbeddedServerBinding) Registry() *DatabaseInstanceRegistry {
	return b.registry
}

// StartEmbedded starts an in-process qrdbd node with the given
// configuration, then injects an SDK client backed by the embedded
// transport into the ConnectionBinding. The server runs until
// StopEmbedded is called.
func (b *EmbeddedServerBinding) StartEmbedded(cfg *EmbeddedConfig) error {
	b.logger.Debug("StartEmbedded called", "storageBackend", cfg.StorageBackend, "raftEnabled", cfg.RaftEnabled)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.running.Load() {
		b.logger.Error("StartEmbedded failed", "error", "already running")
		return &EmbeddedServerError{Op: "start", Err: &AlreadyRunningError{}}
	}

	// The data directory belongs to one run mode. Claim it before anything
	// writes under it -- the audit trail included -- so a start in the
	// other mode is refused with the directory untouched (#658).
	dataDir, dirErr := b.resolveDataDir(cfg)
	if dirErr != nil {
		return &EmbeddedServerError{Op: "start", Err: dirErr}
	}
	runMode := capabilities.ModeStandalone
	if cfg.RaftEnabled {
		runMode = capabilities.ModeRaft
	}
	// A binary that lacks a feature the directory's ledger records refuses
	// it before the claim writes the marker; an unreadable ledger refuses
	// too, and is never read as empty (featuregate.CheckLedger).
	if err := featuregate.CheckLedger(dataDir); err != nil {
		b.logger.Error("StartEmbedded failed", "error", err)
		return &EmbeddedServerError{Op: "start", Err: err}
	}
	if err := lifecycle.ClaimRunMode(dataDir, runMode); err != nil {
		b.logger.Error("StartEmbedded failed", "error", err)
		return &EmbeddedServerError{Op: "start", Err: err}
	}

	// The compliance trail, when enabled, is opened before anything else
	// that writes -- before the node and before the seal barrier -- so it
	// records from the first sealed moment, and a trail that cannot be
	// opened stops the start with nothing running (openEmbeddedAudit). A
	// start that fails later closes it again.
	trail, auditErr := b.openEmbeddedAudit(cfg)
	if auditErr != nil {
		b.logger.Error("StartEmbedded failed", "error", auditErr)
		return &EmbeddedServerError{Op: "start", Err: auditErr}
	}
	dekKeyDir, dekDirErr := embeddedDEKKeyDir(cfg, dataDir)
	if dekDirErr != nil {
		if trail != nil {
			_ = trail.Close()
		}
		b.logger.Error("StartEmbedded failed", "error", dekDirErr)
		return &EmbeddedServerError{Op: "start", Err: dekDirErr}
	}
	started := false
	defer func() {
		if !started && trail != nil {
			_ = trail.Close()
			b.auditTrail = nil
		}
	}()
	b.auditTrail = trail

	// Create the watch hub early so it can be shared between the state
	// machine (to emit change notifications) and the watch service (to
	// deliver them to subscribers). cfg's watch section sizes its buffers
	// and caps the desktop's watches, as qrdbd's does.
	hub := watch.NewHub(server.WatchHubOptions(embeddedWatchConfig(cfg.Watch))...)

	var svcHost service.AdminHost
	// smFactory and shardCfg let the admin service start further shards
	// (AdminService.StartShard) on a raft node. A standalone node leaves
	// them unset: its LocalBackend refuses StartShard itself.
	var smFactory quicraftsm.CreateFunc
	var shardCfg quicraftconfig.Config

	if cfg.RaftEnabled {
		host, createFn, baseShardCfg, err := b.startRaftNode(cfg, hub)
		if err != nil {
			hub.Close()
			return &EmbeddedServerError{Op: "start", Err: err}
		}
		smFactory, shardCfg = createFn, baseShardCfg
		svcHost = &hostAdapter{Host: host, ledger: featuregate.NewDataLedger(dataDir)}
		b.host = host
	} else {
		lb, err := b.startLocalNode(cfg, hub)
		if err != nil {
			hub.Close()
			return &EmbeddedServerError{Op: "start", Err: err}
		}
		svcHost = lb
		b.localBackend = lb
	}

	// Initialize the in-process seal barrier so that all seal-gated
	// services (tenant, ceremony, credential, cert) are available in
	// embedded mode. The barrier is backed by a persistent on-disk pebble
	// seal store and selects its sealing strategy from cfg.SealConfig
	// (defaulting to None / plaintext-at-rest when unset). It is
	// initialized on a fresh data dir and unsealed on restart, so the
	// persistent data-plane store decrypts cleanly across restarts.
	embeddedBarrier, embeddedRegistry, embeddedCred, embeddedCeremonyDir, embeddedPIN, barrierErr :=
		initEmbeddedBarrier(dataDir, cfg.SealConfig, trail)
	if barrierErr != nil {
		b.logger.Warn("embedded: seal barrier unavailable, tenant/ceremony services disabled",
			"error", barrierErr)
	} else {
		// Track the barrier so StopEmbedded can close its persistent seal
		// store and release the on-disk file lock for the next start.
		b.sealBarrier = embeddedBarrier
	}

	// One database manager serves the node, as in qrdbd: the lifecycle
	// node's database service creates and drops through it, and the
	// service registry resolves each named database's record, sealed state
	// and drop fence from it, so a write resolved before DROP DATABASE is
	// refused rather than landing after reclamation or in a same-named
	// replacement.
	// The embedded server has no storage.objstore section: an "objstore"
	// database is served from the "local" provider under dataDir, sealed
	// under the embedded barrier as its data-plane store is.
	// A barrier-bound tenant's objstore database is sealed under its tenant
	// key: the service node is built after this Manager, so the resolver
	// reads it at each open and fails closed until it exists.
	dbObjstoreEnc := atrest.New(embeddedBarrier)
	var dbObjstoreNode atomic.Pointer[lifecycle.Node]
	dbManager := database.NewManager(slog.Default(), dataDir,
		database.WithDefaults(database.Defaults{RunMode: database.RunModeStandalone}),
		database.WithObjstoreOpener(embeddedObjstoreOpener(dataDir, dbObjstoreEnc, dbObjstoreNode.Load, embeddedRegistry)))
	b.dbManager = dbManager

	// Build all services via the shared lifecycle package.
	//
	// SealEnabled is unconditionally true: unlike seal.enabled in the daemon
	// and SDK node config, this composer has no "no barrier at all" state --
	// even its default ("" / "none" / "disabled") mode constructs a real
	// StorageBarrier under seal.NewNoneStrategy above, which already carries
	// go-quicraft's own plaintext WARN. A nil embeddedBarrier here can only
	// mean initEmbeddedBarrier failed, which is reported by the WARN above;
	// it must not also surface as lifecycle.BuildServices' "seal disabled"
	// warning, which is reserved for an actual operator decision to run
	// without a barrier at all (go-qrdb#550 review).
	// A raft node's seal pauses every shard it hosts and refuses shard
	// starts (the admin service's included) while sealed, as on qrdbd: a
	// replica started behind the seal would run unpaused with the keys gone.
	// A standalone node has no Raft shards and leaves it nil.
	var sealPauser service.ShardPauser
	if b.host != nil && cfg.RaftEnabled {
		if p := server.NewShardPauser(b.host, embeddedRegistry, slog.Default()); p != nil {
			sealPauser = p
		}
	}
	svcNode, svcErr := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:                   svcHost,
		ShardPauser:            sealPauser,
		StateMachineFactory:    smFactory,
		DefaultShardConfig:     shardCfg,
		WatchHub:               hub,
		DataDir:                dataDir,
		DatabaseManager:        dbManager,
		SealBarrier:            embeddedBarrier,
		SealEnabled:            true,
		BarrierRegistry:        embeddedRegistry,
		CredentialCoreSvc:      embeddedCred,
		CeremonyDataDir:        embeddedCeremonyDir,
		DEKKeyDir:              dekKeyDir,
		PINBackend:             embeddedPIN,
		AuditLogger:            trail,
		CertKeyProviderFactory: b.certKeyProviderFactory,
		TrustAnchors:           b.trustAnchors,
		ClusterTrustDomain:     embeddedClusterTrustDomain(),
		// The embedded server has no auth.separation_of_duties; FIPS 140-3
		// mode alone makes it strict.
		SeparationOfDuties: wiring.ResolveStrictSeparation(false),
		Logger:             slog.Default(),
	})
	if svcErr != nil {
		hub.Close()
		b.closeDatabaseManager()
		if b.sealBarrier != nil {
			_ = b.sealBarrier.Close()
			b.sealBarrier = nil
		}
		return &EmbeddedServerError{Op: "start", Err: svcErr}
	}
	dbObjstoreNode.Store(svcNode)

	kvSvc := svcNode.KV
	adminSvc := svcNode.Admin

	// Collect embedded transport options for all services.
	opts := []embedded.Option{
		embedded.WithMVCCService(svcNode.MVCC),
		embedded.WithTransactionService(svcNode.Transaction),
		embedded.WithBatchService(svcNode.Batch),
		embedded.WithWatchService(svcNode.Watch),
		embedded.WithLeaseService(svcNode.Lease),
		embedded.WithLockService(svcNode.Lock),
		embedded.WithIndexService(svcNode.Index),
		embedded.WithTimeSeriesService(svcNode.TimeSeries),
		// The desktop's watches are a client's: each holds a
		// watch.max_watchers slot. The node's own watchers do not.
		embedded.WithCountedWatch(),
	}

	if svcNode.User != nil {
		opts = append(opts, embedded.WithUserService(svcNode.User))
	}
	if svcNode.Role != nil {
		opts = append(opts, embedded.WithRoleService(svcNode.Role))
	}
	if svcNode.Tenant != nil {
		opts = append(opts, embedded.WithTenantService(svcNode.Tenant))
	}
	if svcNode.Barrier != nil {
		opts = append(opts, embedded.WithBarrierService(svcNode.Barrier))
	}
	if svcNode.Ceremony != nil {
		opts = append(opts, embedded.WithCeremonyService(svcNode.Ceremony))
	}
	if svcNode.Credential != nil {
		opts = append(opts, embedded.WithCredentialService(svcNode.Credential))
	}
	if svcNode.DEK != nil {
		opts = append(opts, embedded.WithDEKService(newEmbeddedDEKService(svcNode.DEK, dataDir, embeddedDEKKeyDirRel(cfg))))
	}
	if svcNode.Policy != nil {
		opts = append(opts, embedded.WithPolicyService(svcNode.Policy))
	}
	if svcNode.CertProv != nil {
		opts = append(opts, embedded.WithCertProvider(svcNode.CertProv))
	}
	if svcNode.Vector != nil {
		opts = append(opts, embedded.WithVectorService(svcNode.Vector))
	}
	if svcNode.Database != nil {
		opts = append(opts, embedded.WithDatabaseService(svcNode.Database))
	}
	if svcNode.Log != nil {
		opts = append(opts, embedded.WithLogService(svcNode.Log))
	}
	// The node's PIN backend over the seal store, the one its ceremony
	// service verifies against: the transport's SO-PIN-gated barrier verbs
	// (recovery-key generation and deletion) check the operator's PIN
	// against it, as the network transports do with server.WithPINBackend.
	if embeddedPIN != nil {
		opts = append(opts, embedded.WithPINBackend(embeddedPIN))
	}

	// The node's per-(tenant, database) service registry, which every
	// network transport resolves requests through: without it the embedded
	// transport cannot scope a connection to a named database.
	opts = append(opts, embedded.WithServiceRegistry(embeddedServiceRegistry(svcNode, dbManager, embeddedRegistry, cfg.RaftEnabled)))
	// The default ("system") database is served through that registry as
	// well, so it sees only its own keyspace: without this its data plane
	// was the node's raw store, where a Scan, Get or Delete reached every
	// named database's physical keys.
	opts = append(opts, embedded.WithRegistryDefaultDatabase())

	// Collection service uses KV + index from the node.
	opts = append(opts, embedded.WithCollectionService(svcNode.Collection))
	if trail != nil {
		opts = append(opts, embedded.WithAuditLogger(trail))
	}
	// The cluster-wide, per-tenant opt-in replicated audit logger the node
	// builds, so the desktop's replicated-chain verification and replicated
	// queries reach it; its own entitlement check gates each tenant.
	if svcNode.ReplicatedAudit != nil {
		opts = append(opts, embedded.WithReplicatedAuditLogger(svcNode.ReplicatedAudit))
	}
	// The seal store (named secrets sealed under the embedded barrier) is
	// embedded-only (ruling 1234): no network transport serves its data, so
	// the desktop build's binding wires it here, as sdk/go/node does for its
	// client. Without it every SealStoreClient verb on the desktop client
	// answered "SealStore must not be nil".
	if embeddedBarrier != nil {
		sealStore, ssErr := seal.NewSealStore(embeddedBarrier, seal.SealStoreDefaultPrefix, slog.Default())
		if ssErr != nil {
			hub.Close()
			_ = svcNode.Stop(context.Background())
			if b.sealBarrier != nil {
				_ = b.sealBarrier.Close()
				b.sealBarrier = nil
			}
			return &EmbeddedServerError{Op: "start", Err: ssErr}
		}
		opts = append(opts, embedded.WithSealStore(sealStore))
	}

	// Hold a reference to the lifecycle node so StopEmbedded can call Stop.
	b.svcNode = svcNode

	// Expire the local engine's leases. A raft binding runs no local lessor.
	if b.lessor != nil {
		b.stopLeaseExpiry = lifecycle.StartLocalLeaseExpiry(context.Background(), b.lessor, svcNode.Lease, slog.Default())
	}

	// Store the watch hub for cleanup on shutdown.
	b.watchHub = hub

	client, err := b.buildClient(kvSvc, adminSvc, opts...)
	if err != nil {
		b.stopLocalLeaseExpiry()
		if b.watchHub != nil {
			b.watchHub.Close()
			b.watchHub = nil
		}
		if b.svcNode != nil {
			_ = b.svcNode.Stop(context.Background())
			b.svcNode = nil
		}
		b.closeDatabaseManager()
		if b.host != nil {
			_ = b.host.Close()
			b.host = nil
		}
		if b.localBackend != nil {
			_ = b.localBackend.Close()
			b.localBackend = nil
		}
		if b.storage != nil {
			_ = b.storage.Close()
			b.storage = nil
		}
		if b.sealBarrier != nil {
			_ = b.sealBarrier.Close()
			b.sealBarrier = nil
		}
		return &EmbeddedServerError{Op: "start", Err: err}
	}

	ctx, cancel := context.WithCancel(context.Background())
	// The watchers a serving node runs for its whole life, as qrdbd and
	// sdk/go/node start them; StopEmbedded ends them with the node.
	if err := lifecycle.StartNodeWatchers(ctx, svcNode); err != nil {
		b.logger.Warn("embedded: node watchers failed to start", "error", err)
	}
	b.ctx = ctx
	b.cancelFn = cancel
	b.config = cfg
	b.running.Store(true)
	b.conn.SetClient(client)

	// Persist the config so the server can be auto-restored on next launch.
	if err := b.saveConfig(cfg); err != nil {
		b.logger.Warn("embedded: failed to save config", "error", err)
	}

	started = true
	b.logger.Debug("StartEmbedded completed")
	return nil
}

// embeddedServiceRegistry builds the embedded node's per-(tenant, database)
// service registry the way qrdbd's does: the system database is registered
// over the node's service graph, and any other database resolves through
// dbManager, the node's database manager. One record lookup decides each
// resolution: a lookup error fails closed, a name with no record is not
// found, a sealed database is refused, a database with its own barrier over
// its own store is served from that store, and every other database is a
// namespaced view of the graph whose writes carry the database's drop fence,
// so a handle resolved before DROP DATABASE is refused after it. barrierReg
// is the embedded barrier registry the node was built with (nil when the
// barrier is unavailable); raftEnabled selects the shard the graph is served
// by (zero for the engine-direct local backend).
// embeddedObjstoreOpener is the embedded server's objstore database opener.
// The embedded server has no storage.objstore section: an "objstore"
// database is served from the "local" provider under dataDir. The system
// tenant's stores are sealed under nodeEnc, as the data-plane store is; a
// barrier-bound tenant's under its tenant key from barriers, its isolation
// read from the service node node returns at each open (nil until the node
// is built: such an open fails closed).
func embeddedObjstoreOpener(dataDir string, nodeEnc *atrest.Encryptor, node func() *lifecycle.Node, barriers *seal.BarrierRegistry) *lifecycle.DatabaseObjstoreOpener {
	return lifecycle.NewDatabaseObjstoreOpener(dataDir, qrdbconfig.StorageConfig{},
		func() *atrest.Encryptor { return nodeEnc },
		lifecycle.WithObjstoreTenantEncryptor(lifecycle.NewNodeObjstoreTenantEncryptor(dataDir, node,
			func() *seal.BarrierRegistry { return barriers })))
}

func embeddedServiceRegistry(svcNode *lifecycle.Node, dbManager *database.Manager, barrierReg *seal.BarrierRegistry, raftEnabled bool) service.Registry {
	var shardID uint64
	if raftEnabled {
		shardID = defaultShardID
	}
	dbReg := server.NewDatabaseServiceRegistry(lifecycle.SystemDatabase)
	dbReg.Register(lifecycle.SystemDatabase, svcNode.DatabaseServices(lifecycle.SystemDatabase, shardID))
	regOpts := []server.RESTRegistryOption{server.WithRegistryDatabaseManager(dbManager)}
	if svcNode.Tenant != nil {
		regOpts = append(regOpts, server.WithTenantServicer(svcNode.Tenant))
	}
	return server.NewRESTServiceRegistry(dbReg, barrierReg, tenantid.System, regOpts...)
}

// closeDatabaseManager closes the node's database manager, once.
func (b *EmbeddedServerBinding) closeDatabaseManager() {
	if b.dbManager == nil {
		return
	}
	if err := b.dbManager.Close(); err != nil {
		b.logger.Warn("embedded: database manager close failed", "error", err)
	}
	b.dbManager = nil
}

// embeddedClusterTrustDomain is the trust domain the embedded node issues
// tenant principals under and its mTLS authenticator pins. The embedded
// composer carries no auth configuration, so it takes the default an unset
// one takes in the daemon: the cluster's own trust domain
// (config.AuthConfig.EffectiveClusterTrustDomain). Without it every issuer
// would refuse, since a tenant certificate needs a SPIFFE ID SAN agreeing
// with its OU.
func embeddedClusterTrustDomain() string {
	return qrdbconfig.AuthConfig{}.EffectiveClusterTrustDomain()
}

// openEmbeddedAudit opens the compliance trail cfg.Audit enables, under the
// data directory, or returns nil when it is off. A path that leaves the data
// directory is refused with *AuditPathOutsideDataDirError, and a trail that
// cannot be opened -- one a symbolic link would carry out of the data
// directory among them -- with *EmbeddedAuditError: either way the server
// does not start.
// defaultEmbeddedDEKKeyDir is the tenant DEK key directory, relative to
// the data directory, when EmbeddedConfig.DEKKeyDir is empty.
const defaultEmbeddedDEKKeyDir = "dek-keys"

// embeddedDEKKeyDir resolves cfg.DEKKeyDir inside dataDir, creating it
// (0700) when missing, and returns its path for lifecycle.Infra.DEKKeyDir:
// the tenant DEK keyring then wraps under the built-in "software" key-wrap
// provider, as qrdbd's does with --dek-key-dir. The directory is created
// through an os.Root on dataDir, so a symbolic link that resolves outside
// refuses the start.
func embeddedDEKKeyDir(cfg *EmbeddedConfig, dataDir string) (string, error) {
	rel := embeddedDEKKeyDirRel(cfg)
	if filepath.IsAbs(rel) || !filepath.IsLocal(rel) {
		return "", &DEKKeyDirOutsideDataDirError{Path: cfg.DEKKeyDir}
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return "", &DEKKeyDirError{Path: filepath.Join(dataDir, rel), Err: err}
	}
	defer root.Close()
	if err := root.MkdirAll(rel, 0o700); err != nil {
		return "", &DEKKeyDirError{Path: filepath.Join(dataDir, rel), Err: err}
	}
	return filepath.Join(dataDir, rel), nil
}

// embeddedDEKKeyDirRel is the tenant DEK key directory cfg names, relative
// to the data directory and cleaned. The key-wrap provider opens the joined
// path, which is cleaned as well; a raw "alias/../keys" would name another
// directory here when alias is a link.
func embeddedDEKKeyDirRel(cfg *EmbeddedConfig) string {
	if cfg.DEKKeyDir == "" {
		return defaultEmbeddedDEKKeyDir
	}
	return filepath.Clean(cfg.DEKKeyDir)
}

const (
	// embeddedDEKKeyFileSize is the size of a tenant's key file, the one the
	// built-in "software" key-wrap provider requires.
	embeddedDEKKeyFileSize = 32
	// embeddedDEKKeyFileMode is the mode a tenant's key file is created
	// with, and the most it may allow.
	embeddedDEKKeyFileMode fs.FileMode = 0o600
)

// embeddedDEKService is the embedded server's DEK service: the node's own,
// except that Rotate first makes sure the caller's tenant has its key file,
// and that no operation stores a version wrapped under a key file whose
// directory entry may not be durable: a crash could lose the file and keep the
// version. The desktop has no operator to place the file, as qrdbd's does.
type embeddedDEKService struct {
	service.DEKServicer
	dataDir string
	keyDir  string // relative to dataDir

	// syncDir makes the key directory's entries durable:
	// syncEmbeddedDEKKeyDir, or a test's own.
	syncDir embeddedDEKSyncFunc

	// mu is held by every operation that can store a wrapped version, from
	// before it looks at the key file until the version is stored. One
	// rotation creates the file and the others find it, and nothing is
	// wrapped under a file that is published but not yet synced.
	mu sync.Mutex
}

// embeddedDEKSyncFunc syncs keyDir, relative to dataDir, and the directories
// between the two. root is open on dataDir.
type embeddedDEKSyncFunc func(root *os.Root, dataDir, keyDir string) error

// newEmbeddedDEKService returns inner with the tenant's key file, in keyDir
// under dataDir, looked after.
func newEmbeddedDEKService(inner service.DEKServicer, dataDir, keyDir string) *embeddedDEKService {
	return &embeddedDEKService{DEKServicer: inner, dataDir: dataDir, keyDir: keyDir, syncDir: syncEmbeddedDEKKeyDir}
}

// Rotate adds a version to the named key keyName, or to the default keyring
// when keyName is empty, creating the tenant's key file when this is the first
// key of a tenant that has none. An existing file is never replaced:
// one of the wrong size or mode is refused with *DEKKeyFileInvalidError. A
// file missing while the tenant already holds keys is refused with
// *DEKKeyFileMissingError, since a new one could not unwrap them.
func (s *embeddedDEKService) Rotate(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Status resolves the caller's own tenant and refuses any other, a sealed
	// one, and a named key that does not exist, before anything is written.
	st, err := s.Status(ctx, tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if st.DisabledAt != nil || st.DestroyedAt != nil {
		// Neither state is ever left, so this answers with the key's own error
		// and stores nothing; the key file plays no part in it.
		return s.DEKServicer.Rotate(ctx, tenantID, keyName)
	}
	hasKeys := len(st.Versions) > 0
	if !hasKeys {
		named, err := s.ListKeys(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		// A destroyed key is a tombstone without a wrapped key; a disabled one
		// still holds its own.
		hasKeys = slices.ContainsFunc(named, func(k dek.KeyInfo) bool { return k.DestroyedAt == nil })
	}
	if err := ensureEmbeddedDEKKeyFile(s.dataDir, s.keyDir, st.TenantID, hasKeys, s.syncDir); err != nil {
		return nil, err
	}
	return s.DEKServicer.Rotate(ctx, tenantID, keyName)
}

// ensureEmbeddedDEKKeyFile checks the key file name in keyDir (relative to
// dataDir), creating it when it is missing and the tenant holds no keys yet.
// Everything goes through an os.Root on dataDir. On return without an error
// syncDir has made the file's directory entry durable.
// Encrypt is the node's Encrypt. The first one of a tenant's default keyring
// stores version 1, so it runs after the key file is synced; every other one
// stores nothing and does not wait.
func (s *embeddedDEKService) Encrypt(ctx context.Context, tenantID, keyName string, plaintext, aad []byte) (*dek.Sealed, error) {
	if keyName == "" {
		st, err := s.Status(ctx, tenantID, "")
		if err != nil {
			return nil, err
		}
		if len(st.Versions) == 0 {
			s.mu.Lock()
			defer s.mu.Unlock()
			if err := s.syncKeyFile(ctx); err != nil {
				return nil, err
			}
		}
	}
	return s.DEKServicer.Encrypt(ctx, tenantID, keyName, plaintext, aad)
}

// CreateKey is the node's CreateKey, run after the key file is synced. A name
// already taken is refused without looking at the file.
func (s *embeddedDEKService) CreateKey(ctx context.Context, tenantID, keyName string) (*dek.Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// A key that has a status keeps its name for good, so nothing is stored.
	if _, err := s.Status(ctx, tenantID, keyName); err != nil {
		if err := s.syncKeyFile(ctx); err != nil {
			return nil, err
		}
	}
	return s.DEKServicer.CreateKey(ctx, tenantID, keyName)
}

// RewrapKey is the node's RewrapKey, run after the key file is synced. A
// destroyed key is refused without looking at the file.
func (s *embeddedDEKService) RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*dek.Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.Status(ctx, tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if st.DestroyedAt == nil {
		if err := s.syncKeyFile(ctx); err != nil {
			return nil, err
		}
	}
	return s.DEKServicer.RewrapKey(ctx, tenantID, keyName, version)
}

// syncKeyFile makes the entry of the caller's key file durable, whoever
// created it. It creates none: without a file the operation that follows
// fails to wrap. The caller holds mu.
func (s *embeddedDEKService) syncKeyFile(ctx context.Context) error {
	path := filepath.Join(s.dataDir, s.keyDir, tenant.FromContext(ctx))
	root, err := os.OpenRoot(s.dataDir)
	if err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	defer func() { _ = root.Close() }()
	if err := s.syncDir(root, s.dataDir, s.keyDir); err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	return nil
}

func ensureEmbeddedDEKKeyFile(dataDir, keyDir, name string, hasKeys bool, syncDir embeddedDEKSyncFunc) error {
	path := filepath.Join(dataDir, keyDir, name)
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return &DEKKeyFileError{Path: path, Err: fs.ErrInvalid}
	}
	root, err := os.OpenRoot(dataDir)
	if err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	defer func() { _ = root.Close() }()
	keys, err := root.OpenRoot(keyDir)
	if err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	defer func() { _ = keys.Close() }()

	err = checkEmbeddedDEKKeyFile(keys, name, path)
	if errors.Is(err, fs.ErrNotExist) {
		if hasKeys {
			return &DEKKeyFileMissingError{Path: path}
		}
		if err = createEmbeddedDEKKeyFile(keys, name); err != nil {
			return &DEKKeyFileError{Path: path, Err: err}
		}
		err = checkEmbeddedDEKKeyFile(keys, name, path)
	}
	if err != nil {
		return err
	}
	// Synced for a file found as well: an earlier attempt may have created
	// it and failed here.
	if err := syncDir(root, dataDir, keyDir); err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	return nil
}

// checkEmbeddedDEKKeyFile refuses a key file that is not a regular file of
// embeddedDEKKeyFileSize bytes, or whose mode allows more than
// embeddedDEKKeyFileMode. Windows reports no such mode, so it is not checked
// there. A missing file is a *DEKKeyFileError matching fs.ErrNotExist.
func checkEmbeddedDEKKeyFile(keys *os.Root, name, path string) error {
	info, err := keys.Stat(name)
	if err != nil {
		return &DEKKeyFileError{Path: path, Err: err}
	}
	tooOpen := runtime.GOOS != "windows" && info.Mode().Perm()&^embeddedDEKKeyFileMode != 0
	if !info.Mode().IsRegular() || info.Size() != embeddedDEKKeyFileSize || tooOpen {
		return &DEKKeyFileInvalidError{Path: path, Size: info.Size(), Mode: info.Mode()}
	}
	return nil
}

// createEmbeddedDEKKeyFile creates the key file name with a random key. The
// key is written and synced under a temporary name and then linked to name,
// which fails when name exists: the file appears whole or not at all, and
// never replaces another.
func createEmbeddedDEKKeyFile(keys *os.Root, name string) (err error) {
	key := make([]byte, embeddedDEKKeyFileSize)
	defer secure.Wipe(key)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	tmp := ".new-" + rand.Text()
	f, err := keys.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, embeddedDEKKeyFileMode)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, keys.Remove(tmp)) }()
	_, werr := f.Write(key)
	if werr == nil {
		werr = f.Sync()
	}
	if err := errors.Join(werr, f.Close()); err != nil {
		return err
	}
	return keys.Link(tmp, name)
}

// syncEmbeddedDEKKeyDir syncs keyDir and each directory above it up to
// dataDir, whose own entries the start may have just created. Windows cannot
// sync a directory handle; NTFS journals the entry with the file.
func syncEmbeddedDEKKeyDir(root *os.Root, dataDir, keyDir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	for dir := filepath.Clean(keyDir); ; dir = filepath.Dir(dir) {
		d, err := root.OpenRoot(dir)
		if err != nil {
			return err
		}
		if err := errors.Join(fsync.SyncRoot(d, filepath.Join(dataDir, dir)), d.Close()); err != nil {
			return err
		}
		if dir == "." {
			return nil
		}
	}
}

func (b *EmbeddedServerBinding) openEmbeddedAudit(cfg *EmbeddedConfig) (audit.AuditLogger, error) {
	if cfg.Audit == nil || !cfg.Audit.Enabled {
		return nil, nil
	}
	rel := cfg.Audit.Path
	if rel == "" {
		rel = audit.DefaultTrailFile
	}
	if filepath.IsAbs(rel) || !filepath.IsLocal(rel) {
		return nil, &AuditPathOutsideDataDirError{Path: cfg.Audit.Path}
	}
	dataDir, err := b.resolveDataDir(cfg)
	if err != nil {
		return nil, err
	}
	// The trail is confined to the data directory: a symbolic link in it, at
	// the trail's name or at a directory on its path, that resolves outside
	// refuses the start rather than carrying the trail there.
	trail, err := audit.OpenTrailIn(dataDir, rel)
	if err != nil {
		return nil, &EmbeddedAuditError{Path: filepath.Join(dataDir, rel), Err: err}
	}
	return trail, nil
}

// metricsText gathers what a node serves on /metrics, through the same
// gatherer (server.MetricsGatherer: the process registry and the shared Raft
// registry), and returns it in the text exposition format.
// It does not take b.mu: running is atomic and both registries are
// process-wide and outlive the server, so a scrape never waits on a start or
// stop and a scrape racing StopEmbedded returns either the text or the
// not-running error. Unexported, so Wails binds no second metrics method.
func (b *EmbeddedServerBinding) metricsText() (string, error) {
	if !b.running.Load() {
		return "", &EmbeddedServerError{Op: "metrics", Err: &NotRunningError{}}
	}
	families, err := server.MetricsGatherer().Gather()
	if err != nil {
		return "", &EmbeddedServerError{Op: "metrics", Err: err}
	}
	var out strings.Builder
	for _, mf := range families {
		if _, err := expfmt.MetricFamilyToText(&out, mf); err != nil {
			return "", &EmbeddedServerError{Op: "metrics", Err: err}
		}
	}
	return out.String(), nil
}

// StopEmbedded shuts down the embedded host or local backend, cancels
// the server context, clears stored configuration, and disconnects the
// SDK client.
func (b *EmbeddedServerBinding) StopEmbedded() error {
	b.logger.Debug("StopEmbedded called")
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.running.Load() {
		b.logger.Error("StopEmbedded failed", "error", "not running")
		return &EmbeddedServerError{Op: "stop", Err: &NotRunningError{}}
	}
	// The sweeper revokes through the backend closed below; stop it, and
	// wait for it, first.
	b.stopLocalLeaseExpiry()
	// The node's own watchers read the hub: they end, and are waited for,
	// before it closes.
	if b.svcNode != nil {
		_ = b.svcNode.Stop(context.Background())
		b.svcNode = nil
	}
	if b.watchHub != nil {
		b.watchHub.Close()
		b.watchHub = nil
	}
	b.closeDatabaseManager()
	if b.host != nil {
		_ = b.host.Close()
		b.host = nil
	}
	if b.localBackend != nil {
		_ = b.localBackend.Close()
		b.localBackend = nil
	}
	// Close underlying storage (pebble/file) to release file locks so the
	// server can be restarted without "lock held by current process".
	if b.storage != nil {
		if err := b.storage.Close(); err != nil {
			b.logger.Warn("embedded: storage close failed", "error", err)
		}
		b.storage = nil
	}
	// Close the seal barrier to release its persistent seal-store file lock.
	if b.sealBarrier != nil {
		if err := b.sealBarrier.Close(); err != nil {
			b.logger.Warn("embedded: seal barrier close failed", "error", err)
		}
		b.sealBarrier = nil
	}
	// The trail closes last: everything above may still record on it.
	if b.auditTrail != nil {
		if err := b.auditTrail.Close(); err != nil {
			b.logger.Warn("embedded: compliance audit trail close failed", "error", err)
		}
		b.auditTrail = nil
	}
	if b.cancelFn != nil {
		b.cancelFn()
		b.cancelFn = nil
	}
	// Stop all per-database instances.
	if b.registry != nil {
		_ = b.registry.StopAll()
	}
	b.running.Store(false)
	b.config = nil
	b.conn.SetClient(nil)
	b.logger.Debug("StopEmbedded completed")
	return nil
}

// HasSavedConfig returns true when a saved embedded configuration exists
// on disk. The frontend calls this on startup to determine whether to
// auto-start the embedded server or show the database wizard.
func (b *EmbeddedServerBinding) HasSavedConfig() bool {
	path, err := b.configPath()
	if err != nil {
		return false
	}
	_, statErr := os.Stat(path)
	return statErr == nil
}

// RestoreEmbedded loads a saved embedded configuration from disk and
// starts the embedded server. Returns NoSavedConfigError when no config
// file exists.
func (b *EmbeddedServerBinding) RestoreEmbedded() error {
	b.logger.Debug("RestoreEmbedded called")
	cfg, err := b.loadConfig()
	if err != nil {
		return err
	}
	// In the desktop app every binding resolves its client from the
	// connection manager's active profile; a standalone server started here
	// would be invisible to them. Connect the saved config as an embedded
	// profile instead.
	if b.conn != nil && b.conn.manager != nil {
		return b.conn.manager.restoreEmbedded(cfg)
	}
	return b.StartEmbedded(cfg)
}

// SavedConfig returns the saved embedded configuration, the one
// RestoreEmbedded would start, so the frontend can match it to a profile.
// Returns NoSavedConfigError when no config file exists.
func (b *EmbeddedServerBinding) SavedConfig() (*EmbeddedConfig, error) {
	return b.loadConfig()
}

// ClearSavedConfig removes the saved embedded configuration from disk.
func (b *EmbeddedServerBinding) ClearSavedConfig() error {
	path, err := b.configPath()
	if err != nil {
		return err
	}
	if removeErr := os.Remove(path); removeErr != nil && !os.IsNotExist(removeErr) {
		return &ConfigSaveError{Path: path, Err: removeErr}
	}
	return nil
}

// configPath returns the file path for the persisted embedded config.
func (b *EmbeddedServerBinding) configPath() (string, error) {
	configDir, err := os.UserConfigDir()
	if err != nil {
		return "", &DataDirCreateError{Path: "~/.config", Err: err}
	}
	dir := filepath.Join(configDir, "qrdb")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", &DataDirCreateError{Path: dir, Err: err}
	}
	return filepath.Join(dir, embeddedConfigFile), nil
}

// saveConfig persists the embedded config as JSON to disk so the server
// can be auto-restored on the next application launch.
func (b *EmbeddedServerBinding) saveConfig(cfg *EmbeddedConfig) error {
	path, err := b.configPath()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return &ConfigSaveError{Path: path, Err: err}
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return &ConfigSaveError{Path: path, Err: err}
	}
	b.logger.Debug("embedded config saved", "path", path)
	return nil
}

// loadConfig reads the persisted embedded config from disk.
func (b *EmbeddedServerBinding) loadConfig() (*EmbeddedConfig, error) {
	path, err := b.configPath()
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, &NoSavedConfigError{}
		}
		return nil, &ConfigLoadError{Path: path, Err: err}
	}
	var cfg EmbeddedConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, &ConfigLoadError{Path: path, Err: err}
	}
	b.logger.Debug("embedded config loaded", "path", path, "backend", cfg.StorageBackend)
	return &cfg, nil
}

// startLocalNode creates a LocalBackend for non-Raft storage modes.
// It creates a storage backend and wraps it in the appropriate store engine
// based on the engine choice. The provided watch hub is attached for write
// notifications.
func (b *EmbeddedServerBinding) startLocalNode(cfg *EmbeddedConfig, hub *watch.Hub) (*backend.LocalBackend, error) {
	dataDir, err := b.resolveDataDir(cfg)
	if err != nil {
		return nil, err
	}

	// Create storage backend.
	stg, err := b.createStorage(cfg, dataDir)
	if err != nil {
		return nil, err
	}
	// Retain a reference so StopEmbedded can close it and release file locks.
	b.storage = stg

	// Create store engine. Every backend -- memory, file, pebble and objstore
	// alike -- defaults to "mvcc": secondary indexes and time series are
	// storage-backed, so they work identically over any storage.Storage (see
	// pkg/server/lifecycle.NewLocalEngine). "kv" is kept as an explicit,
	// non-default opt-in only; it is never chosen silently.
	engineType := cfg.StoreEngine
	if engineType == "" {
		engineType = "mvcc"
	}

	var sm backend.SMAdapter

	switch engineType {
	case "kv":
		opts := []engine.KVOption{
			engine.WithKVWatchHub(hub),
		}
		kvEng := engine.NewKVEngine(stg, opts...)
		// An engine that could not restore the index catalog storage records
		// refuses every write and index read; the start reports it, as
		// sdk.NewEmbeddedKVStore does, rather than serve a store whose index
		// set storage does not hold.
		if err := kvEng.Update(context.Background(), nil, nil); err != nil {
			return nil, &SMOpenError{Backend: engineType, Err: err}
		}
		sm = kvEng

	case "mvcc":
		// The canonical raft-free composition, with a named lessor the
		// binding sweeps (see StartEmbedded): an engine whose lessor nothing
		// sweeps grants leases whose keys are never deleted.
		lr := lease.NewLessor()
		eng, engErr := lifecycle.NewLocalEngine(localBackendType(cfg.StorageBackend), stg, hub, lr)
		if engErr != nil {
			return nil, &SMOpenError{Backend: engineType, Err: engErr}
		}
		b.lessor = lr
		sm = eng

	default:
		return nil, &UnknownEngineError{Engine: engineType}
	}

	// The data directory's activation ledger records each data feature before
	// the feature's first write.
	return backend.NewLocalBackendWithLedger(sm, featuregate.NewDataLedger(dataDir)), nil
}

// localBackendType maps the binding's storage backend name onto the database
// backend type lifecycle.NewLocalEngine composes an engine for. An empty
// name and "pebbledb" mean pebble, as in createStorage.
func localBackendType(name string) database.BackendType {
	switch name {
	case "memory":
		return database.BackendMemory
	case "file":
		return database.BackendFile
	default:
		return database.BackendPebble
	}
}

// stopLocalLeaseExpiry stops the lease-expiry sweeper, if one runs, and waits
// for it to exit. It is called before the backend the sweeper revokes
// through is closed.
func (b *EmbeddedServerBinding) stopLocalLeaseExpiry() {
	if b.stopLeaseExpiry != nil {
		b.stopLeaseExpiry()
		b.stopLeaseExpiry = nil
	}
	b.lessor = nil
}

// createStorage creates the appropriate storage.Storage backend based on
// the configured backend name. Returns the storage, an optional pebble handle
// (non-nil for pebble backends), and any error.
func (b *EmbeddedServerBinding) createStorage(cfg *EmbeddedConfig, dataDir string) (storage.Storage, error) {
	backendName := cfg.StorageBackend
	if backendName == "" {
		backendName = "pebble"
	}

	switch backendName {
	case "memory":
		return memory.NewStorage(), nil

	case "file":
		stg, err := file.New(filepath.Join(dataDir, "file"))
		if err != nil {
			return nil, &DataDirCreateError{Path: dataDir, Err: err}
		}
		return stg, nil

	case "pebble", "pebbledb":
		pebbleDir := filepath.Join(dataDir, "pebble")
		stg, err := pebbleStorage.New(pebbleStorage.DefaultConfig(pebbleDir))
		if err != nil {
			if isPebbleLockError(err) {
				return nil, &DataDirLockedError{Path: pebbleDir, Err: err}
			}
			return nil, &SMOpenError{Backend: "pebble", Err: err}
		}
		return stg, nil

	default:
		return nil, &UnknownBackendError{Backend: backendName}
	}
}

// startRaftNode creates a single-node Raft host, starts a shard, and
// waits for leader election to complete. It also returns the state machine
// factory and the base shard configuration the node's shard was started
// with, which the admin service starts further shards with
// (lifecycle.Infra.StateMachineFactory / DefaultShardConfig). The node's own
// shard hands every change it applies to hub; a further shard has no hub.
func (b *EmbeddedServerBinding) startRaftNode(cfg *EmbeddedConfig, hub *watch.Hub) (*quicraft.Host, quicraftsm.CreateFunc, quicraftconfig.Config, error) {
	// Resolve state machine type from the storage backend name.
	smType := resolveStorageSM(cfg.StorageBackend)
	furtherFn, err := statemachine.Resolve(smType)
	if err != nil {
		return nil, nil, quicraftconfig.Config{}, &SMResolveError{Name: smType, Err: err}
	}

	dataDir, err := b.resolveDataDir(cfg)
	if err != nil {
		return nil, nil, quicraftconfig.Config{}, err
	}

	// Determine shard and replica IDs.
	shardID := defaultShardID
	replicaID := defaultReplicaID
	raftAddr := defaultRaftAddr

	if cfg.RaftConfig != nil {
		if cfg.RaftConfig.ShardID != 0 {
			shardID = cfg.RaftConfig.ShardID
		}
		if cfg.RaftConfig.ReplicaID != 0 {
			replicaID = cfg.RaftConfig.ReplicaID
		}
		if cfg.RaftConfig.RaftAddress != "" {
			raftAddr = cfg.RaftConfig.RaftAddress
		}
	}

	nodeFn := embeddedNodeCreateFunc(smType, hub)
	createFn := func(shard, replica uint64) any {
		if shard == shardID {
			return nodeFn(shard, replica)
		}
		return furtherFn(shard, replica)
	}

	hostCfg, shardCfg := buildEmbeddedRaftConfigs(dataDir, raftAddr, shardID, replicaID)

	// Create the host. Single-node embedded mode disables the network
	// transport since all communication is in-process.
	host, err := quicraft.NewHost(hostCfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		return nil, nil, quicraftconfig.Config{}, &HostCreateError{Err: err}
	}

	// Start the shard with a single-node initial member map.
	members := map[uint64]string{replicaID: raftAddr}
	if err := host.StartShard(members, false, createFn, shardCfg); err != nil {
		_ = host.Close()
		return nil, nil, quicraftconfig.Config{}, &ShardStartError{ShardID: shardID, Err: err}
	}

	// Wait until the shard can serve a linearizable read before returning:
	// its leader is known AND has committed an entry in its term. Until then
	// the first SyncPropose fails "not leader" and the first SyncRead fails
	// quicraft.ErrReadIndexNotReady. This is the wait every host-open path
	// shares (server.WaitForShardServing).
	if err := server.WaitForShardServing(context.Background(), host, shardID); err != nil {
		_ = host.Close()
		return nil, nil, quicraftconfig.Config{}, &ShardStartError{ShardID: shardID, Err: err}
	}

	return host, createFn, shardCfg, nil
}

// embeddedNodeCreateFunc builds the state machine of a raft node's own shard:
// the type smType names in the registry (resolveStorageSM), with every change
// it applies handed to hub, which the node's watch service and its own
// watchers read.
func embeddedNodeCreateFunc(smType string, hub *watch.Hub) quicraftsm.CreateFunc {
	if smType == "mvcc" {
		return store.NewMVCCCreateFuncWith(nil, store.WithWatchHub(hub))
	}
	return store.NewPebbleCreateFuncWith(nil, func(s *store.PebbleStateMachine) { s.SetWatchHub(hub) })
}

// resolveDataDir determines and creates the data directory.
func (b *EmbeddedServerBinding) resolveDataDir(cfg *EmbeddedConfig) (string, error) {
	dataDir := cfg.DataDir
	if dataDir == "" {
		configDir, err := os.UserConfigDir()
		if err != nil {
			return "", &DataDirCreateError{Path: "~/.config", Err: err}
		}
		dataDir = filepath.Join(configDir, "qrdb", "data")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", &DataDirCreateError{Path: dataDir, Err: err}
	}
	return dataDir, nil
}

// buildClient creates the embedded transport and SDK client from the
// service layer interfaces.
func (b *EmbeddedServerBinding) buildClient(kvSvc service.KVServicer, adminSvc service.AdminServicer, opts ...embedded.Option) (*sdk.Client, error) {
	transport, err := embedded.New(kvSvc, adminSvc, opts...)
	if err != nil {
		return nil, &TransportCreateError{Err: err}
	}

	client, err := sdk.NewClient(transport)
	if err != nil {
		return nil, &ClientCreateError{Err: err}
	}

	if err := client.Connect(context.Background()); err != nil {
		_ = client.Close()
		return nil, &ClientCreateError{Err: err}
	}

	return client, nil
}

// isPebbleLockError reports whether err originates from Pebble failing to
// acquire the directory lock file. Pebble returns a plain error whose message
// contains "lock held by current process" when the same process attempts to
// open the same database directory twice, which happens when two embedded
// server profiles share the same dataDir.
// embeddedWatchConfig returns the embedded server's watch section as the YAML
// config's, the zero value -- default buffer, no cap -- when w is nil.
func embeddedWatchConfig(w *EmbeddedWatchConfig) qrdbconfig.WatchConfig {
	if w == nil {
		return qrdbconfig.WatchConfig{}
	}
	return qrdbconfig.WatchConfig{BufferSize: w.BufferSize, MaxWatchers: w.MaxWatchers}
}

func isPebbleLockError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "lock held by current process")
}

// resolveStorageSM maps a user-facing storage backend name to the
// state machine type registered in the statemachine registry. Used
// only in Raft mode. Defaults to "pebble" for unknown backends.
func resolveStorageSM(bknd string) string {
	smTypes := map[string]string{
		"pebble":   "pebble",
		"pebbledb": "pebble",
		"mvcc":     "mvcc",
	}
	if sm, ok := smTypes[bknd]; ok {
		return sm
	}
	return "pebble"
}

// buildEmbeddedRaftConfigs builds the Raft host and shard configuration for
// embedded mode, which is unconditionally single-node and transport-less.
//
// ListenAddress mirrors RaftAddress because no real network listener is ever
// created (WithoutTransport). AllowZeroDeploymentID permits the default zero
// value since embedded mode has no cross-cluster risk.
//
// Both transport-less Raft tunings apply here without qualification: the host
// has no network, so its WAN RTT inheritance is simply wrong for it, and its
// single shard can never acquire a peer and so is permanently its own quorum.
// See cluster.TransportlessRTTMillisecond and cluster.SingleNodeElectionRTT
// (go-qrdb#250).
func buildEmbeddedRaftConfigs(dataDir, raftAddr string, shardID, replicaID uint64) (quicraftconfig.HostConfig, quicraftconfig.Config) {
	hostCfg := quicraftconfig.HostConfig{
		WALDir:                filepath.Join(dataDir, "wal"),
		NodeHostDir:           filepath.Join(dataDir, "nodehost"),
		RaftAddress:           raftAddr,
		ListenAddress:         raftAddr,
		AllowZeroDeploymentID: true,
	}
	cluster.ApplyTransportlessHostTuning(&hostCfg)

	shardCfg := quicraftconfig.Config{
		ShardID:   shardID,
		ReplicaID: replicaID,
	}
	cluster.ApplyTransportlessShardTuning(&shardCfg)

	return hostCfg, shardCfg
}
