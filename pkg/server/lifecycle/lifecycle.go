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

// Package lifecycle provides shared service construction for qrdbd daemon
// and embedded GUI modes. BuildServices accepts already-initialised
// infrastructure (Host, WatchHub, optional seal barrier) and constructs the
// complete service graph, returning a Node that aggregates all services and
// their closers.
//
// This is Step 1 of the lifecycle refactor: service construction only. TLS
// bootstrap, storage open, and barrier init remain with callers for now and
// will be moved in subsequent steps.
package lifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	quicraftconfig "github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/internal/useridgen"
	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/bootstrap"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterca"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/enrollpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/invite"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/logger"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secret"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	vectorstorage "github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantadmin"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/trustanchor"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// Infra holds already-initialised infrastructure that BuildServices requires.
// Callers are responsible for constructing each field before calling
// BuildServices: storage backends, Raft host, watch hub, and (when seal is
// enabled) barrier and registry.
type Infra struct {
	// Host is the node host (Raft adapter or LocalBackend), both its data
	// host and its Raft-admin host: the node composes the admin, rebalance
	// and snapshot services over it as well as the data services. Required.
	Host service.AdminHost

	// StateMachineFactory creates the state machine of a shard the admin
	// service starts on request (AdminService.StartShard, through
	// service.WithStateMachineFactory). A raft composer passes a factory of
	// the type its system shard runs. The factory must not share per-shard
	// subsystems (lessor, watch hub, log chain) with a running shard: the
	// admin service opens new shards with it, and opening a state machine
	// restores those subsystems from that shard's storage, replacing what a
	// running shard holds. Without it StartShard refuses with
	// *service.NoStateMachineFactoryError on every transport. A standalone
	// (LocalBackend) node leaves it unset: its backend refuses StartShard
	// itself.
	StateMachineFactory sm.CreateFunc

	// DefaultShardConfig is the base Raft configuration of a shard the admin
	// service starts on request (service.WithDefaultShardConfig).
	// AdminService.StartShard overwrites its ShardID, ReplicaID and
	// MemberIdentities per request. Applied only with StateMachineFactory;
	// a standalone (LocalBackend) node leaves it unset.
	DefaultShardConfig quicraftconfig.Config

	// NoRevisionHistory declares that the system shard's state machine keeps
	// no MVCC revision history (see StateMachineKeepsRevisionHistory). The
	// MVCC service then reports a lease-attached put without reading it back
	// (service.WithoutRevisionHistory), and revision-answering surfaces
	// refuse to serve over it.
	NoRevisionHistory bool

	// WatchHub delivers change events between the state machine and watchers.
	// Required.
	WatchHub *watch.Hub

	// DataDir is the base data directory used for vector storage, database
	// metadata, and (when SealBarrier is non-nil) the certificate store.
	// Required unless Backend is database.BackendMemory.
	DataDir string

	// Backend is this node's primary KV engine's backend type
	// (database.BackendMemory, BackendPebble, BackendFile, BackendObjstore,
	// BackendRaft). BuildServices uses it, not DataDir's emptiness, to
	// decide whether vector storage follows the primary engine into
	// memory (go-qrdb#578): the zero value is NOT database.BackendMemory,
	// so a caller that leaves this unset gets the persistent (Pebble) path
	// and, with it, DataDir's existing "required" contract enforced -- a
	// caller requesting a persistent backend with no DataDir is refused
	// with EmptyVectorDataDirError rather than silently handed an
	// in-memory vector store a restart or a failover would lose. Only an
	// EXPLICIT database.BackendMemory opts into the in-memory vector path;
	// leaving DataDir empty is not, on its own, a declaration of intent.
	Backend database.BackendType
	// StoreBackendUnproven is set when the data plane is a composer's
	// storage-factory store whose backend nothing proves (a wrapper the
	// node cannot name, nodestore.BackendOf): Backend is then only what
	// storage.backend says, not evidence the store is durable. The barrier
	// credential strategy keeps its records under the system seal barrier
	// and never moves them onto such a store (credentialStoreOnDataPlane).
	StoreBackendUnproven bool

	// DatabaseManager is an already-open database manager. When non-nil it
	// is used directly; when nil BuildServices creates a new manager rooted
	// at DataDir. Callers that create the manager themselves (e.g. to run
	// migrations before service construction) should pass it here.
	DatabaseManager *database.Manager

	// SharedDatabaseNames, when non-nil, lists the database names besides
	// SystemDatabase that the shared system store serves a tenant without a
	// catalog record: the configured SQL default database and every
	// database registered in the shared database registry. The node-key
	// log probe calls it each time it runs, so a tightening to strict also
	// sees a tenant's data under those names (go-qrdb#1565).
	SharedDatabaseNames func() []string

	// DatabaseDefaults are the node's database_defaults, filled into a
	// database record at creation by the manager BuildServices creates
	// when DatabaseManager is nil.
	DatabaseDefaults database.Defaults

	// KVOptions are optional configuration options applied when constructing
	// the KVService. Used for codec injection in daemon mode.
	KVOptions []service.KVServiceOption

	// SealBarrier is the initialised storage barrier. When non-nil, the
	// barrier, credential, ceremony, cert, and tenant services are wired.
	// When nil, those services are omitted from the Node and will be nil.
	SealBarrier *seal.StorageBarrier

	// SealEnabled records the caller's own configuration decision (its
	// seal.enabled equivalent) independent of whether SealBarrier ended up
	// non-nil. A composer sets this from the config value it read BEFORE
	// attempting to construct a barrier, never by inspecting SealBarrier
	// afterward: a barrier that was requested but failed to construct
	// (a bad passphrase, a corrupt seal store, a strategy error) leaves
	// SealBarrier nil too, and SealEnabled is what keeps that construction
	// failure from being reported as an operator's decision to run without
	// encryption. Defaults to false (matching seal.enabled's own default)
	// for composers that never intended a barrier at all; a composer for
	// which "no barrier" is not a state it ever chooses (for example, one
	// that always builds at least a none-strategy barrier) should set this
	// true unconditionally so the plaintext-at-rest warning below never
	// misattributes one of ITS failures either.
	SealEnabled bool

	// Encryptor is the single at-rest encryption authority for all Pebble
	// stores opened by BuildServices (vector storage, etc.). When nil,
	// BuildServices derives a no-op Encryptor from SealBarrier so that
	// callers that only set SealBarrier continue to work unchanged.
	// Prefer passing an Encryptor built by the daemon once so all stores
	// share the same instance.
	Encryptor *atrest.Encryptor

	// BarrierRegistry manages per-tenant barrier lifecycle. Required when
	// SealBarrier is non-nil.
	BarrierRegistry *seal.BarrierRegistry

	// RaftAddrToNodeID maps this cluster's known Raft addresses to their
	// decimal replica-ID string (the same form volume.NodeReport.NodeID
	// carries), built from whatever topology source the composer has at
	// boot time -- the static --peers map for static discovery, or
	// cluster.Member.NodeID/Address for dynamic membership. It is the seam
	// the volume-pool-health ReplicaFilter (security review item 5) uses
	// to translate a placement candidate's raftAddr into the NodeID a
	// pool's per-node health report is keyed by. Nil or a miss is treated
	// as "cannot verify" by that filter, not as "healthy" -- see
	// newVolumePoolHealthFilter's own doc comment.
	RaftAddrToNodeID map[string]string

	// StrategyRegistry is the canonical name→factory lookup for sealing
	// strategies. When BarrierKeyProvider is nil, the TenantService resolves
	// per-tenant barrier strategies through seal.NewBarrierKeyProvider over
	// this registry. When both are nil it knows only the built-in software
	// strategies (passphrase, none).
	StrategyRegistry seal.StrategyRegistry

	// BarrierKeyProvider is the seam through which this node obtains the
	// strategy that seals its own key for a tenant barrier. A composer
	// (go-xkms) injects a hardware- or KMS-backed provider here; it wins
	// over StrategyRegistry.
	BarrierKeyProvider seal.BarrierKeyProvider

	// CredentialCoreSvc is the core credential service built on top of the
	// SealBarrier. Required when SealBarrier is non-nil.
	CredentialCoreSvc *credentials.CredentialService

	// CeremonyDataDir is the data directory for the ceremony service. When
	// empty and SealBarrier is non-nil, it defaults to DataDir/seal.
	CeremonyDataDir string

	// CeremonyCA is an optional certificate authority used to sign Security
	// Officer CSRs outside the full initialization ceremony. When non-nil it
	// is wired into the ceremony service via SetCA, which never overwrites a
	// CA already set. Nil on a joiner, a founder restart and a BYO-TLS node:
	// the sealed window then serves only the holder operations that verify,
	// and BuildServices installs Key A via ReplaceCA once it is readable
	// after unseal. Daemon deployments pass the
	// node's cluster CA here so officer certificates chain to the same CA
	// the server trusts for mTLS client authentication.
	CeremonyCA ceremony.CeremonyCA

	// ServerCertPEM is this node's own TLS server (leaf) certificate PEM,
	// threaded into ceremony.CeremonyConfig.ServerCertPEM so qrdb init can
	// compute its SPKI pin from it on a BYO-TLS node (CeremonyCA nil,
	// because ceremonyCAFromBundle has no CA private key to issue a
	// different certificate with). Ignored when CeremonyCA is non-nil: the
	// CA self-issues its own TLS certificate in that case, unchanged.
	ServerCertPEM []byte

	// ClientCACertPEM is this node's configured client-authentication
	// trust anchor PEM, threaded into
	// ceremony.CeremonyConfig.ClientCACertPEM so the bring-your-own-
	// certificate admin-credential path has a pool to validate against on
	// a BYO-TLS node. Ignored when CeremonyCA is non-nil.
	ClientCACertPEM []byte

	// CeremonyCoreSvc is an already-constructed core ceremony service to
	// reuse instead of building a new one. The sealed-window boot phase
	// (BuildSealServicesOnly) accumulates in-memory state — enclave-stored
	// shares and cache-only officer registrations — that must survive into
	// the post-unseal service graph; threading the instance here preserves
	// it. When nil a fresh ceremony service is constructed.
	CeremonyCoreSvc *ceremony.CeremonyService

	// ClusterTrustDomain is the node's effective SPIFFE trust domain
	// (auth.cluster_trust_domain, or its default when unset). The
	// certificate provider (cert.WithTrustDomain), certificate enrollment,
	// the bootstrap admin and the ceremony (SetTrustDomain) mint every
	// tenant-principal certificate with the SPIFFE ID SAN under it that
	// agrees with its OU, so the mTLS authenticator's pinned derivation
	// resolves the certificates this node issues. It must be the value the
	// authenticator pins. Empty mints none: every issuer refuses instead.
	ClusterTrustDomain string

	// CertKeyProviderFactory, when non-nil, replaces Key B's built-in
	// per-tenant cakey.SoftwareProvider entirely (the CA key provider seam,
	// cert.WithKeyProviderFactory): every client-certificate signature is
	// routed through it, resolved fresh per tenant, and no software key is
	// ever generated or stored under __sys:cert_ca/ for any tenant. An
	// embedder (go-xkms) injects an HSM/TPM/KMS-backed factory here via
	// server.WithCertKeyProviderFactory, resolved before BuildServices runs
	// (see CryptoOptions) for the same reason StrategyRegistry is: the
	// factory must be in place before the CertProvider is constructed
	// below, not after.
	CertKeyProviderFactory cakey.ProviderFactory

	// CertProvider, when non-nil, replaces the built-in
	// cert.DefaultCertProvider -- the login CA (Key B) that issues, revokes,
	// lists and bundles client certificates -- with an embedder's own
	// (go-xkms's CRL/OCSP-capable CA), on every transport and in the
	// client-trust pool. It is used where the built-in one would be built, on
	// a node with a barrier registry. The client-trust pool admits its
	// certificates only when it also implements clienttrust.CertSource.
	// Mutually exclusive with CertKeyProviderFactory, which configures the
	// built-in provider only: BuildServices refuses both with
	// *CertProviderConflictError.
	CertProvider cert.CertProvider

	// TrustAnchors, when non-nil, replaces the built-in per-tenant trust
	// anchor store (trustanchor.NewKVRegistry over the replicated system
	// store): every tenant's registered anchors -- what a bring-your-own
	// login certificate must chain to -- are read and managed through it. An
	// embedder (go-xkms) injects its own trust store through
	// server.WithTrustAnchors (resolved by server.ResolveCryptoOptions and
	// forwarded here by the SDK node builders) and a thin
	// trustanchor.Registry adapter.
	TrustAnchors trustanchor.Registry

	// MTLSBindingPolicy is the operator's auth.mtls_binding_policy, as
	// configured. Under "required" the user service refuses every change that
	// would leave the bootstrap admin unable to log in by certificate
	// (user.WithBootstrapAdminBindingRequired), so no transport can lock the
	// admin out. An unrecognised value fails BuildServices. Empty means
	// "enrolled".
	MTLSBindingPolicy string

	// SeparationOfDuties is the strict separation-of-duties posture, as
	// wiring.ResolveStrictSeparation resolves it from auth.separation_of_duties
	// and FIPS 140-3 mode. Tenant onboarding refuses, under it, a tenant SO
	// that shares the first admin's username or key.
	SeparationOfDuties bool

	// AuthEnabled is the node's auth.enabled. A node with authentication
	// disabled has no authorizer and binds every caller to the tenant it
	// names, so its tenant service refuses an explicit strict tenant policy
	// (tenant.WithAuthenticationDisabled) and the cluster.IsolationPolicy
	// verb a strict floor, and RefuseStrictTenantsWithoutAuth refuses its
	// start over a persisted strict tenant. The zero value is disabled: a
	// composer that does not set it gets the refusals.
	AuthEnabled bool
	// PINBackend holds the node's SO and User PINs. Composers wire either
	// an injected (hardware) backend or NewSealStorePINBackend over the
	// node-local seal store. When nil every PIN-gated operation fails
	// closed with pin.ErrBackendNotConfigured: there is no fallback.
	PINBackend pin.PINBackend

	// FactorRegistry resolves the authentication factors share holders
	// enrol and answer quorum challenges with. The built-in mtls factor is
	// always available; hardware factors (FIDO2, PIV, ...) are registered
	// by the composer.
	FactorRegistry *authfactors.FactorRegistry

	// AuditLogger is the node's compliance audit trail. The ceremony service
	// records every share-holder event on it -- system, recovery, tenant and
	// database scopes alike, each keyed by its owning tenant -- so a composer
	// that serves a sealed window passes the SAME trail to
	// BuildSealServicesOnly as to BuildServices, opened before the window:
	// that is where holders claim envelopes and unseal quorums are gathered.
	// Nil records no holder events.
	AuditLogger audit.AuditLogger

	// AuditFailurePolicy is the node's audit failure posture
	// (auth.audit_failure_policy). A holder registration, claim and rekey
	// opening are recorded before they take effect and, under FailClosed --
	// the zero value -- refused when the trail cannot record them.
	AuditFailurePolicy audit.FailurePolicy

	// ReplicatedAuditPlatformEnabled governs whether the system tenant's own
	// platform events (those carrying no tenant at all) are additionally
	// written to the cluster-wide replicated audit chain
	// (docs/audit/architecture.md#cluster-wide-replicated-trail). An
	// ordinary tenant's events are governed by its own
	// quota.Entitlements.AllowReplicatedAudit instead -- the system tenant
	// is never provisioned through that per-tenant path. Defaults to false:
	// the replicated chain is opt-in, matching the per-tenant entitlement's
	// own secure default.
	ReplicatedAuditPlatformEnabled bool

	// InvitationTTL is auth.invitation_ttl, the raw configured value: how
	// long an invitation (users:invite) stays redeemable. Empty takes
	// config.DefaultInvitationTTLString; parsed by buildEnrollmentServices
	// (config.ParseInvitationTTL), the same validation Config.Validate
	// already applies.
	InvitationTTL string

	// InvitationRedeemLimit is auth.invitation_redeem_limit: the per-source
	// and per-tenant policies the redemption throttle enforces. Zero fields
	// take the config defaults.
	InvitationRedeemLimit qrdbconfig.InvitationRedeemLimitConfig

	// InvitationRequireKeyPin is auth.invitation_require_key_pin: when true,
	// every invitation must be pinned to the invited user's key, for
	// compliance profiles that must never issue a bearer-only token.
	InvitationRequireKeyPin bool

	// RegistrationMode is auth.registration_mode, the raw configured node
	// default account registration mode of every tenant without its own
	// (config.ParseRegistrationMode; empty is invite_only).
	RegistrationMode string

	// RegistrationGate is the composer's RegistrationGate the public
	// Register verb consults before it creates an account; nil admits
	// every request an open tenant allows.
	RegistrationGate service.RegistrationGate

	// Logger is used for service-level structured logging. When nil,
	// slog.Default() is used.
	Logger *slog.Logger

	// EmbeddingConfig configures the embedding provider registry. When
	// Providers is empty no embedding service is constructed and Node.Embedding
	// remains nil.
	EmbeddingConfig qrdbconfig.EmbeddingConfig

	// RAGConfig configures the Retrieval-Augmented Generation pipeline.
	// Node.RAG is only non-nil when EmbeddingConfig.Providers is non-empty and
	// a vector service is available.
	RAGConfig qrdbconfig.RAGConfig

	// ImportSession bounds a chunked import session (config.ImportSession,
	// "import_session:" in YAML): a session's total staged bytes, its chunk
	// count, a tenant's concurrent open sessions, and the session lease's
	// TTL. The zero value resolves to the same package defaults
	// WithImportSessionLimits documents, so a caller that leaves this unset
	// gets production bounds, not unbounded staging.
	ImportSession qrdbconfig.ImportSessionConfig

	// Index caps the system shard's secondary indexes (config.Index,
	// "index:" in YAML). The zero value leaves them unlimited.
	Index qrdbconfig.IndexConfig

	// TimeSeries caps the system shard's metric names
	// (config.TimeSeries.MaxMetrics, "timeseries.max_metrics" in YAML). The
	// zero value leaves them unlimited.
	TimeSeries qrdbconfig.TimeSeriesConfig

	// ReplicaID is this node's Raft replica identifier (config.Raft.ReplicaID).
	// It seeds the coordination-free Snowflake generator that assigns uint64
	// user IDs, keeping IDs globally unique across cluster members. Defaults
	// to 1 (standalone) when zero. Must be <= 1023 (the Snowflake node field).
	ReplicaID uint64

	// DefaultTenantQuotas are the operator-configured default resource quotas
	// applied to tenants whose own quotas are unset. When nil, nil-quota
	// tenants fall back to the zero-value Quotas (all limits at system default).
	DefaultTenantQuotas *quota.Quotas

	// DefaultTenantEntitlements are the operator-configured default feature
	// entitlements applied to tenants whose own entitlements are unset. When
	// nil, nil-entitlement tenants fall back to the conservative built-in
	// defaults (prefix-only isolation; dedicated raft/volume denied).
	DefaultTenantEntitlements *quota.Entitlements

	// SignedInitTTL is tenant.signed_init_ttl, parsed: how long a signed
	// barrier-init reference stays redeemable. Zero is tenant.SignedInitTTL.
	SignedInitTTL time.Duration

	// Profile, when non-nil, is the effective capability profile for this
	// node (build tags x run mode x config, config.EffectiveCapabilities).
	// It is pinned onto the AdminService so the node reports its own truth
	// even when several nodes share one process (the SDK). When nil, the
	// AdminService falls back to the process-global capabilities view.
	Profile *capabilities.Capabilities

	// BackupSink, when non-nil, is wired into the Backup service so backup
	// artifacts (shard payloads + metadata) are persisted durably instead of
	// held only in the daemon process's memory. Without it, backups do not
	// survive a process restart, which makes them unusable for disaster
	// recovery. The caller constructs and owns the sink's lifecycle (e.g. the
	// storage.Storage it wraps); BuildServices only reads from it.
	BackupSink service.BackupSink

	// DEKProvider, when non-nil, replaces the software dek.Keyring as the
	// engine behind the tenant DEK service. It is the seam a composer fills
	// with a device-backed implementation that holds each tenant's keys
	// without exporting them (go-xkms hardware, composed by go-quicbaas). Nil
	// keeps the software keyring, wrapped through KeyWrapRegistry /
	// KeyWrapProvider. keywrap.Provider stays the key-wrap seam; this is the
	// DEK-engine seam beside it.
	DEKProvider dek.Provider

	// HeadSignerProvider, when non-nil, creates every verifiable log's
	// head-signing key and signs its heads. It is the seam a composer fills
	// with a provider that keeps the key on a device or in a KMS and hands
	// back only its reference and public key (go-xkms hardware, composed by
	// go-quicbaas). Nil keeps the software provider over each log's own
	// sealed k/<version> record.
	HeadSignerProvider vlog.HeadSignerProvider

	// Clock, when non-nil, is the time source for the node's security time
	// gates: lease expiry, the invitation-redeem and holder-act limiters. Nil is the real clock.
	Clock clock.Clock

	// InvitationRedeemLimiter, when non-nil, throttles invitation redemption
	// in place of the built-in per-node token bucket. It is asked once per
	// source address and once per tenant, under the policies the config
	// resolves. BuildServices does not close an injected limiter; its owner
	// does.
	InvitationRedeemLimiter ratelimit.Limiter

	// HolderActLimiter, when non-nil, throttles share-holder acts (claim,
	// approve, ceremony steps) in place of the built-in per-node token
	// bucket. BuildServices does not close an injected limiter.
	HolderActLimiter ratelimit.Limiter

	// KeyWrapRegistry is the canonical name->factory lookup for key-wrap
	// (KEK) providers the Backup service resolves BackupOptions.
	// KeyProviderID through. qrdb provides a default registry holding only
	// the built-in "software" provider (confined to KeyDir, below); go-xkms
	// and other embedders register hardware or cloud-KMS providers into
	// their own registry and inject it here -- the same WithStrategyRegistry
	// composition shape, applied to key wrapping instead of sealing.
	KeyWrapRegistry keywrap.Registry

	// KeyWrapProvider is the narrower sibling of KeyWrapRegistry for an
	// embedder with exactly one additional provider and no registry of its
	// own: it is registered into the default registry under its own
	// ProviderID(). Mutually composable with KeyWrapRegistry left nil.
	KeyWrapProvider keywrap.Provider

	// KeyDir is the directory the built-in "software" key-wrap provider's
	// key files must live inside, confined via *os.Root
	// (keywrap.NewSoftwareProvider) -- every key file BackupOptions.KeyRef
	// / RestoreOptions.DecryptionKeyRef names is a bare file name inside
	// it, never a path (go-qrdb security review, backup-encrypt-default
	// #B4). Only consulted when KeyWrapRegistry is nil. Empty leaves the
	// built-in "software" provider unusable (BackupKeyDirNotConfiguredError
	// on first use) without disabling encrypted backups altogether -- a
	// composer that supplies KeyWrapRegistry or KeyWrapProvider needs no
	// KeyDir at all.
	KeyDir string

	// DEKKeyDir is KeyDir's counterpart for the tenant DEK keyring's own
	// "software" provider instance (dek.WithKeyDir) -- a distinct
	// directory from KeyDir because the keyring's key references default
	// to tenant IDs, a different naming domain than backup's
	// operator-chosen names. KeyWrapRegistry/KeyWrapProvider, when set,
	// are shared with the DEK keyring too (one KEK seam, two consumers);
	// only the key directory is DEK-specific. Empty leaves the keyring's
	// default "software" provider unusable (dek.ErrKeyDirNotConfigured on
	// first Encrypt/Rotate) without disabling the keyring service itself.
	DEKKeyDir string

	// DEKProviderID is the keywrap.Provider ID the software tenant DEK
	// keyring wraps every new version's key under (dek.WithProviderID). The
	// provider must be reachable through KeyWrapRegistry or KeyWrapProvider,
	// or be the built-in "software" one. Empty keeps the built-in
	// "software" provider. Existing versions keep the provider they were
	// wrapped under. Ignored when DEKProvider is set.
	DEKProviderID string

	// DEKKeyRef maps a tenant ID to the key reference the software tenant
	// DEK keyring wraps that tenant's new versions under (dek.WithKeyRef).
	// It must return a reference the DEKProviderID provider resolves. Nil
	// keeps the tenant ID itself as the reference. Ignored when DEKProvider
	// is set.
	DEKKeyRef func(tenantID string) string

	// ClusterSealer makes node, tenant and database seals reach every node
	// once the cluster has activated cluster-seal, and lets an unseal clear
	// a cluster seal record. A composer passes a clusterseal.Deferred here
	// and sets its Monitor once the host, the services and the feature gate
	// exist. Nil, or an unset Deferred, seals this node only.
	ClusterSealer clusterseal.Sealer

	// ShardPauser pauses every Raft shard the node hosts before a node seal
	// wipes a key, and resumes them once the node barrier is unsealed
	// (server.NewShardPauser). A raft composer passes one built over its
	// host; nil -- a standalone node -- pauses nothing.
	ShardPauser service.ShardPauser

	// AuthMethodVocabulary, when non-nil, is the permitted-method vocabulary of
	// THIS node's auth chain (usually middleware.AuthMethodVocabulary's
	// IsAuthMethod, bound once the node's middleware is built). Every user
	// store BuildServices creates validates written policies against it
	// (user.WithAuthMethodVocabulary). Nil means the built-in tokens only.
	AuthMethodVocabulary func(method string) bool

	// ClusterCAKeyProvider, when non-nil, replaces the built-in cluster CA
	// (Key A) entirely: BuildServices never constructs a
	// cakey.SoftwareProvider and never reads or writes
	// clusterca.Prefix ("__sys:cluster_ca/"). This is the injection seam an
	// embedder (go-xkms) uses to back Key A with an HSM/TPM/KMS, via
	// cakey.Adapter. See docs/certificate-authority/architecture.md, "The
	// CA key provider seam".
	ClusterCAKeyProvider cakey.Provider

	// ClusterCACertPEM and ClusterCAKeyPEM carry an in-memory cluster CA
	// generated before any store existed (the bootstrap crash window; see
	// docs/certificate-authority/architecture.md, "Bootstrap crash window").
	// Both are empty on every boot after the key has been confirmed
	// persisted into the replicated store — the caller's local cache of the
	// key is deleted at that point, so there is nothing left to pass.
	// Ignored when ClusterCAKeyProvider is set, or when NoClusterCAKey is
	// true. See cakey.SoftwareProvider.AdoptIfAbsent for the adoption
	// semantics.
	ClusterCACertPEM []byte
	ClusterCAKeyPEM  []byte

	// NoClusterCAKey, when true and ClusterCAKeyProvider is nil, leaves
	// Node.ClusterCAProv nil instead of constructing the built-in
	// cakey.SoftwareProvider. This node has no cluster CA key of its own,
	// by the operator's choice -- a BYO-TLS deployment (explicit
	// --tls-ca-file/--tls-cert-file/--tls-key-file) whose operator-supplied
	// CA certificate is a trust anchor qrdb was never handed the private
	// key for, not bootstrap material for Key A. See
	// docs/certificate-authority/architecture.md, "server TLS identity and
	// the cluster/login CA are separate concerns".
	//
	// Every CA-dependent verb already refuses with its own typed error when
	// ClusterCAProv (or the CeremonyCA it backs) is nil -- ceremony-sign-csr
	// and officer-register return ErrCANotInitialized, and
	// AdminService.MintJoinToken returns ClusterJoinTokenNotConfiguredError
	// because cmd/qrdbd never calls SetClusterJoinTokenStore without a
	// provider. Setting NoClusterCAKey only stops the built-in provider from
	// silently generating -- and persisting -- a self-issued cluster CA key
	// nobody asked this node to hold. CertProv (Key B, the per-tenant login
	// CA) is unaffected: it is a different trust domain and is built
	// unconditionally in the same block.
	NoClusterCAKey bool

	// wrapVectorStorage, when non-nil, wraps the vector storage before the
	// vector service and the node's closers take it. It is unexported: the
	// package's own tests use it to hold a background vector job in flight
	// and observe the shutdown order around it (#1171).
	wrapVectorStorage func(vectorstorage.Storage) vectorstorage.Storage
}

// Node aggregates all services built by BuildServices and provides a
// coordinated Stop method that closes resources in reverse order. A Node
// must not be copied: it owns its closers and the client trust pool
// WireTrustAnchors wired, and a copy would share the first and detach the
// second.
type Node struct {
	// sqlDateMicroseconds decides whether SQL tables are created in the
	// current table layout (see sqlDateGate). Set by BuildServices.
	sqlDateMicroseconds service.TableLayoutGate
	// dbManager is the node's database manager, which the catalog watch
	// (StartCatalogWatch) drives; nil until BuildServices sets it.
	dbManager *database.Manager
	// tenantUnsealed tells the catalog watch when an isolated tenant's home
	// becomes readable here, so its pass finds that tenant's records (see
	// StartCatalogWatch); nil without a barrier registry.
	tenantUnsealed tenantUnsealNotifier
	// homeBackend and homeDataDir are the node's storage backend and data
	// directory, with which AttachLocalTenantHomes opens each isolated
	// tenant's standalone home; set by BuildServices.
	homeBackend database.BackendType
	homeDataDir string
	// homeMaxIndexes is the node's secondary-index cap (index.max_indexes),
	// which each standalone home's index service enforces as a Raft
	// tenant's does; set by BuildServices.
	homeMaxIndexes int
	// homeStorage is the node's storage section, with which each standalone
	// home opens; recorded through internal/homestorage before
	// AttachLocalTenantHomes.
	homeStorage qrdbconfig.StorageConfig
	// localHomes opens the standalone homes; set by AttachLocalTenantHomes.
	localHomes *LocalTenantHomes

	// hostRoleSeeder is the in-process host's built-in role seeder (ruling
	// 1957), set when the tenant service is composed; see BuiltInRoleSeeder.
	hostRoleSeeder *BuiltInRoleSeeder

	// Core data-plane services.
	KV          service.KVServicer
	Admin       service.AdminServicer
	MVCC        service.MVCCKVServicer
	Batch       service.BatchServicer
	Transaction service.TransactionServicer
	Lease       service.LeaseServicer
	Index       service.IndexServicer
	TimeSeries  service.TimeSeriesServicer
	Watch       service.WatchServicer

	// Lock is the node's lock servicer over the node's RAW, pre-namespace
	// engines. It is the registry-LESS composition's servicer -- the embedded
	// transport, and single-database servers -- where the whole store and the
	// caller's own keyspace are the same set. A multi-tenant server must NOT
	// serve locks from it: a lock key carries no tenant segment, so every
	// tenant would take the same lock (go-qrdb#455). Those servers resolve
	// through service.Registry.LockService instead, which builds a lock
	// service over the (tenant, database)-namespaced engines, and the
	// transports prefer the registry whenever one is configured.
	Lock service.LockServicer

	Collection service.CollectionServicer
	Database   service.DatabaseServicer
	Vector     service.VectorServicer

	// Cluster operations services. Rebalance inspects/moves shards via the
	// host; Backup snapshots/restores shards via the host's snapshot/export
	// APIs (see NewHostShardSnapshotProvider).
	Rebalance service.RebalanceServicer
	Backup    service.BackupServicer

	// AI/ML services. Both are nil when no embedding providers are configured
	// (EmbeddingConfig.Providers is empty) or when the qrdb_vector build tag
	// is absent.
	Embedding service.EmbeddingServicer
	RAG       service.RAGServicer

	// Auth services backed by KV storage.
	User user.UserServicer
	Role role.RoleServicer

	// Group is the IAM group store (go-qrdb#1651): a group carries roles of
	// its tenant, and its members (recorded on the user record) hold them.
	Group group.GroupServicer

	// Security services. All are nil when no SealBarrier was provided.
	Barrier    service.BarrierServicer
	Ceremony   service.CeremonyServicer
	Credential service.CredentialServicer
	Tenant     tenant.TenantServicer
	CertProv   cert.CertProvider

	// ReplicatedAudit is the cluster-wide, per-tenant-opt-in replicated
	// audit sink (docs/audit/architecture.md#cluster-wide-replicated-trail):
	// Emit proposes protocol.OpAuditAppend, and Query/VerifyTenantChain read
	// back from whichever shard serves the tenant. It is always non-nil --
	// resolving a tenant's entitlement before every call, so toggling it
	// takes effect on the tenant's very next request -- but Emit and Query
	// are no-ops for a tenant whose entitlement is off, exactly as if no
	// replicated sink existed at all. It is additional to, never a
	// replacement for, the node-local trail every subsystem already writes
	// through: this is exposed separately so a caller can read the
	// cluster-wide chain specifically, which the node-local trail cannot
	// answer for (it is one node's disk, not Raft-replicated).
	ReplicatedAudit *service.OptInAuditLogger

	// TenantTrail is the same replicated chain without the opt-in gate:
	// each tenant's own trail, which an isolated tenant keeps in its home
	// group. Records a tenant is owed whatever its entitlement -- an
	// operator's access to its identity records -- go here, and a trail
	// that is sealed, unavailable or unsupported refuses them.
	TenantTrail audit.AuditLogger

	// OperatorAccessTrail is where an operator's access to a tenant's
	// identity records is written for that tenant: TenantTrail, joined with
	// the node-local trail when the composition has one. The tenant admin's
	// ordinary audit query reads the node-local trail and, only when the
	// tenant is entitled, the replicated chain; without the node-local leg a
	// tenant that has not opted in to replicated audit could never read the
	// record it is owed. Either leg failing refuses the access (fail-closed).
	OperatorAccessTrail audit.AuditLogger

	// ClusterCAProv is the cluster CA (Key A) provider: the built-in
	// cakey.SoftwareProvider over the replicated store, or
	// Infra.ClusterCAKeyProvider when one was injected. Nil when neither
	// exists -- a BYO-TLS node built with Infra.NoClusterCAKey and no
	// injected provider -- in which case CertProv (Key B) is still
	// non-nil: the two keys are separate trust domains, and only Key A is
	// ever withheld this way. Used for node-leaf issuance and member-side
	// cluster-join CSR signing (pkg/clusterenroll).
	ClusterCAProv cakey.Provider

	// TrustAnchors is every tenant's registered trust anchors. A composer
	// installs it on its client-auth trust pool
	// (clienttrust.Pool.SetTrustAnchors); WireTrustAnchors does both steps.
	TrustAnchors trustanchor.Registry

	// ClientTrustChanges announces every change to the set of CAs a client
	// certificate may chain to: a trust anchor added or removed, and a
	// tenant's login CA coming into use (cert.WithNewCAHook) -- the moment a
	// tenant onboarded a moment ago first has a CA to trust. A composer
	// subscribes its trust pool's Invalidate, so the next handshake sees the
	// change instead of waiting out the pool's cache.
	ClientTrustChanges *trustanchor.Changes

	// clientTrust is the trust pool WireTrustAnchors wired, which
	// TenantOnboarding rebuilds before answering a create so this node's
	// next handshake admits the admin certificate the answer carries. Nil
	// until wired; a node with no pool has no client trust to rebuild.
	clientTrust atomic.Pointer[clienttrust.Pool]

	// CertTargets is the certificate target guard every verb that binds a key
	// applies: certs:issue and certs:enroll through CertEnrollment (internally,
	// unconditionally), and users:add_cert_binding through the auth
	// middleware (AuthMiddleware.AuthorizeCertBindingTarget).
	CertTargets service.CertTargetGuard

	// PendingAdmins holds the first admins of tenants whose identity records
	// are behind their own not-yet-initialized barrier (pkg/tenantadmin), on
	// platform storage. A strict tenant's record is its username and key
	// fingerprint only, deleted once its barrier is set up.
	PendingAdmins tenantadmin.Store

	// adminCompletion is the hook that writes a tenant's pending first admin
	// (completePendingTenantAdmin), kept for CompletePendingTenantAdminOnce.
	// Nil until the tenant service is built.
	adminCompletion tenant.BarrierReadyHook

	// PendingSOs holds the security officers of those same tenants, named at
	// tenant create, until their barrier is up (the __sys:pending-so record);
	// a strict tenant's as PendingAdmins.
	PendingSOs tenantadmin.Store

	// BarrierInit is the per-node barrier init records and anchors
	// (pkg/barrierinit) every tenant barrier init claims its owner's
	// statement through. Nil exactly when Tenant is.
	BarrierInit *BarrierInit

	// PlacementPolicy is the tenants' signed placement policies
	// (pkg/placementpolicy) every transport sets and reads them through, and
	// tenant create checks a submitted one with. Nil exactly when Tenant is.
	PlacementPolicy *placementpolicy.Service

	// CertEnrollment is the certificate issue/enrol and trust-anchor service
	// every transport delegates to; TenantOnboarding the tenant-create one.
	// Both are nil exactly when CertProv is.
	CertEnrollment   service.CertEnrollmentServicer
	TenantOnboarding service.TenantOnboardingServicer
	// onboarding is TenantOnboarding's concrete service, which AttachSOPINs
	// gives the SO PIN seam once the node's SO authenticator is built.
	onboarding *service.TenantOnboardingService
	// nodeLocalAudit is the node-local audit trail alone, before
	// BuildServices joins it with ReplicatedAudit.
	nodeLocalAudit audit.AuditLogger
	// onboardingAudit is the tenant onboarding service's audit wiring
	// (buildOnboardingAudit).
	onboardingAudit onboardingAuditWiring

	// Invitations is the invitation self-enrolment service every transport's
	// users:invite and (unauthenticated) redemption verbs delegate to. Nil
	// exactly when CertEnrollment is: both require CertProv, and redemption
	// issues through the same Key B CA SignCertificate does.
	Invitations service.InvitationServicer

	// Registration is the public Register verb and the node default
	// registration mode GetTenantRegistrationMode resolves against. Nil
	// exactly when Invitations is: it shares its credential path.
	Registration *service.RegistrationService

	// TenantEnrollment reads and changes the tenants' enrollment settings
	// (enrollment.ek_required) in the store StoreResolver routes each
	// tenant to. Nil exactly when StoreResolver is.
	TenantEnrollment *enrollpolicy.Service

	// StoreResolver maps a tenant ID to the KVStore backing its IAM data.
	// It is non-nil only when a BarrierRegistry was supplied: barrier-mode
	// tenants route their user/role records through their own TenantBarrier
	// while prefix/system tenants use the shared system store. It is a
	// forward seam for the SDK to expose; there is no SDK accessor yet.
	StoreResolver tenant.StoreResolver

	// UserAuthFactor is the M14 user-side auth-factor service, TENANT-ROUTED
	// through StoreResolver. It is non-nil exactly when StoreResolver is: the
	// resolver is the tenant boundary of factor resolution (go-qrdb#393), so a
	// composition that cannot resolve a tenant gets no factor service rather
	// than one serving every tenant out of one keyspace.
	UserAuthFactor service.UserAuthFactorServicer

	// DEK is the per-tenant data encryption keyring service. It is non-nil
	// exactly when StoreResolver is: the keyring is a record in each
	// tenant's resolved store, so it inherits that store's replication,
	// barrier encryption, sealed-tenant refusal and teardown.
	DEK service.DEKServicer

	// Log is the verifiable-log service. It rides the audit resolver, so
	// it is non-nil whenever the build carries the qrdb_vlog tag, and nil
	// when it does not. Its head-signing keys come from
	// Infra.HeadSignerProvider, or the software provider when that is nil.
	Log service.LogService

	// Policy is the tenant-scoped ABAC policy store. It is non-nil exactly
	// when StoreResolver is: each policy is a record in its tenant's
	// resolved store, so it inherits that store's replication, barrier
	// encryption and sealed-tenant refusal.
	Policy service.PolicyServicer

	// KeyspaceReclaim reclaims a dropped database's data from the store it
	// shares with other databases. It is always non-nil and is already wired
	// into the database manager; it is exposed so a composer that serves
	// volume-isolated tenants can attach the StoreResolver that routes their
	// keys to their dedicated per-tenant Host (SetStoreResolver), which does
	// not exist yet at the point BuildServices runs.
	KeyspaceReclaim *service.KeyspaceReclaimService

	// ReclaimSweeper drains pending reclaim jobs (go-qrdb#547) -- durable
	// records of keyspace an operation orphaned instead of deleting inline:
	// TRUNCATE TABLE's superseded generation, RENAME INDEX's old name (see
	// service.ReclaimJob). It is always non-nil, built here -- the one
	// composition point every composer shares -- so that starting its Run
	// loop is never a construction a composer can forget (go-qrdb#174). Every
	// composer that serves relational DDL (the daemon, the SDK node) starts
	// Run on every node; the server installs its resolver.
	ReclaimSweeper *service.ReclaimSweeper

	// PlacementStore is the replicated placement table for dedicated tenant
	// Raft groups (Phase 4c). It is always non-nil: the DatabaseService writes
	// a database's computed placement here on create, and the daemon threads it
	// into the RaftBackendFactory so the table is the source of truth for
	// resolving a dedicated-raft database's shard.
	PlacementStore *placement.Store

	// PlacementChanges is the placement table's change feed: every placement
	// written or deleted, as this node applies it. Replica forwarding drops a
	// cached leader from it. It is a feed only, over the same replicated
	// keys; every write goes through PlacementStore. PlacementStore itself
	// keeps no feed, so the tenant shard reconciler converges on its poll.
	PlacementChanges PlacementChanges

	// ClusterMigStore is the replicated coordination plane for cluster-wide
	// enable-encryption migrations (Phase D). It lives in the same system KV as
	// the placement table; the daemon threads it into the migration coordinator +
	// per-node reconciler. Non-nil whenever the system KV is available.
	ClusterMigStore *clustermig.Store

	// closers are called in reverse order on Stop.
	closers []func() error

	// adminCompletionBounds bounds each pending-admin completion
	// (completePendingTenantAdmin); zero takes
	// bootstrap.AdminCompletionBounds' defaults.
	adminCompletionBounds bootstrap.AdminCompletionBounds

	// homeLeader answers whether this node leads a tenant's home group; set
	// by AttachTenantHomes, unset on a node that is every tenant's only
	// writer.
	homeLeader atomic.Pointer[databaseLeadership]

	// logGroups is the verifiable-log service's barrier group source; its
	// groups are attached by AttachTenantHomes.
	logGroups *logGroups
	// homeGroupRouters are the audit and log resolvers the node serves
	// from; AttachTenantHomes attaches the tenant homes to each, so an
	// isolated tenant's trail and logs apply in its home group.
	homeGroupRouters []homeGroupRouter

	// homeSource is the tenant home source AttachTenantHomes or
	// AttachLocalTenantHomes attached; nil until one is. See TenantHomes.
	homeSource atomic.Pointer[attachedHomeSource]

	// credentialCore is the core credential service Credential wraps
	// (Infra.CredentialCoreSvc); nil on a node built without one. Set
	// before the node is published and never written after. Never
	// exported: see TenantScopedCredentialRetrieve.
	credentialCore *credentials.CredentialService

	// work is what the node runs on its own behalf; Stop cancels it and
	// waits for it before any closer runs.
	work nodeWork
}

// TenantScopedCredentialRetrieve builds the tenant-scoped credential retrieve
// for this node (secret.NewTenantScopedCredentialRetrieve) from the given
// barrier registry, the node's attached tenant home source (TenantHomes) and
// the core credential service its Credential service wraps. A request whose
// context names a tenant reads that tenant's own credential store, under the
// tenant's barrier; it never falls back to the system store.
//
// The builder returns secret.ErrTenantScopedRetrieveUnavailable, wrapped
// with the missing part, when the registry, the tenant home source or the
// core credential service is missing. The returned function resolves the
// home source and core service on every call, so it keeps serving after the
// home source is re-attached, and fails with the same typed error if a part
// is gone.
//
// The core credential service itself is never exported: only this
// retrieve, which routes every tenant request through the tenant's store.
func (n *Node) TenantScopedCredentialRetrieve(
	registry *seal.BarrierRegistry,
	tenantIDFromCtx func(context.Context) (string, bool),
) (secret.CredentialRetrieveFunc, error) {
	if _, _, err := n.tenantScopedRetrieveParts(registry); err != nil {
		return nil, err
	}
	return func(ctx context.Context, name string) (*secure.Buffer, error) {
		homes, core, err := n.tenantScopedRetrieveParts(registry)
		if err != nil {
			return nil, err
		}
		return secret.NewTenantScopedCredentialRetrieve(registry, homes, core, tenantIDFromCtx)(ctx, name)
	}, nil
}

// tenantScopedRetrieveParts resolves the node's parts the tenant-scoped
// retrieve needs, or a wrapped secret.ErrTenantScopedRetrieveUnavailable
// naming the first missing one.
func (n *Node) tenantScopedRetrieveParts(registry *seal.BarrierRegistry) (tenant.HomeStoreSource, *credentials.CredentialService, error) {
	if n == nil {
		return nil, nil, fmt.Errorf("%w: node services not built", secret.ErrTenantScopedRetrieveUnavailable)
	}
	if registry == nil {
		return nil, nil, fmt.Errorf("%w: no barrier registry (seal disabled or sealed)", secret.ErrTenantScopedRetrieveUnavailable)
	}
	homes := n.TenantHomes()
	if homes == nil {
		return nil, nil, fmt.Errorf("%w: no tenant home source attached", secret.ErrTenantScopedRetrieveUnavailable)
	}
	if n.credentialCore == nil {
		return nil, nil, fmt.Errorf("%w: no core credential service", secret.ErrTenantScopedRetrieveUnavailable)
	}
	return homes, n.credentialCore, nil
}

// addCloser registers a closer to be called during Stop.
func (n *Node) addCloser(fn func() error) {
	n.closers = append(n.closers, fn)
}

// Stop cancels the work the node runs on its own behalf and waits for it,
// then calls all registered closers in LIFO order. All errors are collected;
// the first non-nil error is returned.
func (n *Node) Stop(_ context.Context) error {
	n.work.stop()
	var firstErr error
	for i := len(n.closers) - 1; i >= 0; i-- {
		if err := n.closers[i](); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// StopWork cancels what the node runs on its own behalf -- the tenant admin
// completions and the barrier-init watcher -- and waits for it to return.
// Shutdown calls it before it closes the Raft hosts, so none of that work
// goes on retrying reads and writes against a host that is closing; Stop
// calls it again, which is a no-op. The work it cancels is retried state,
// not durability: a pending admin record is completed at the tenant's next
// barrier unseal or status read, and an init statement is delivered by the
// next start's watcher.
func (n *Node) StopWork() {
	n.work.stop()
}

// BuildServices constructs all service-layer objects from the provided
// already-initialised infrastructure. It does not open storage, create
// listeners, or initialize the seal barrier — those responsibilities remain
// with the caller.
//
// Services that depend on a seal barrier (Barrier, Ceremony, Credential,
// Tenant, CertProv) are constructed only when infra.SealBarrier is non-nil.
// The returned Node always has KV, Admin, MVCC, Batch, Transaction, Lease,
// Index, TimeSeries, Watch, Lock, Collection, Database, and Vector populated
// (or non-nil errors returned for construction failures).
func BuildServices(ctx context.Context, infra Infra) (*Node, error) {
	if infra.Host == nil {
		return nil, &NilHostError{}
	}
	if infra.WatchHub == nil {
		return nil, &NilWatchHubError{}
	}
	if infra.CertProvider != nil && infra.CertKeyProviderFactory != nil {
		return nil, &CertProviderConflictError{}
	}

	log := infra.Logger
	if log == nil {
		log = slog.Default()
	}

	n := &Node{sqlDateMicroseconds: sqlDateGate(infra.Host)}

	// Wire the cluster-wide replicated audit sink (phase 2,
	// docs/audit/architecture.md#cluster-wide-replicated-trail). The
	// isolation and entitlement lookups are bound to n itself rather than a
	// snapshot: n.Tenant is populated later in this function (several
	// branches below, depending on infra.SealBarrier / infra.BarrierRegistry),
	// but every Emit/Query/VerifyTenantChain call happens long after
	// BuildServices has returned, by which point n.Tenant -- if this
	// composition has one at all -- is already set, so the lookups pick it
	// up automatically with no restart.
	//
	// The replicated audit logger and the verifiable-log service's audit
	// route share one resolver, so an isolated tenant's audit instance
	// (system/audit) is written and read in its home group, under its barrier
	// (n.logGroups, attached with the home groups): a sealed tenant barrier
	// refuses its audit appends and reads as it refuses its other writes.
	// Prefix, system and unregistered tenants keep the system shard, and so
	// does a barrier tenant of a standalone node, which has no home groups.
	// logResolver routes a tenant's other logs.
	n.logGroups = &logGroups{host: infra.Host}
	logResolver := service.NewSystemShardLogResolver(infra.Host, shard.ShardKV, &nodeAuditIsolationLookup{node: n}, n.logGroups)
	n.homeGroupRouters = append(n.homeGroupRouters, logResolver)
	auditResolver := &homeAuditResolver{
		host:      infra.Host,
		shardID:   shard.ShardKV,
		isolation: &nodeAuditIsolationLookup{node: n},
		groups:    n.logGroups,
	}
	n.TenantTrail = service.NewReplicatedLogger(auditResolver)
	// auditRoutes answers a strict tightening's probe: a barrier tenant with
	// a chain on the system shard, under the node key, is not tightened.
	auditRoutes := service.NewSystemShardAuditResolver(infra.Host, shard.ShardKV, &nodeAuditIsolationLookup{node: n})
	n.homeGroupRouters = append(n.homeGroupRouters, auditRoutes)
	n.ReplicatedAudit = service.NewOptInAuditLogger(
		n.TenantTrail,
		&nodeAuditEntitlementLookup{node: n},
		infra.ReplicatedAuditPlatformEnabled,
	)
	// Every ordinary Emit call already made through infra.AuditLogger below
	// (the node-local trail) now ALSO reaches the replicated chain when the
	// event's tenant is entitled -- the fix for "nothing ever proposes
	// OpAuditAppend" (architecture.md's Status section). A composition that
	// passed no node-local logger at all (infra.AuditLogger nil) gets none
	// here either: introducing a sink where the caller asked for none would
	// change its behavior, not merely extend it.
	n.OperatorAccessTrail = n.TenantTrail
	if infra.AuditLogger != nil {
		n.nodeLocalAudit = infra.AuditLogger
		n.OperatorAccessTrail = audit.NewAggregateLogger(infra.AuditLogger, n.TenantTrail)
		infra.AuditLogger = audit.NewAggregateLogger(infra.AuditLogger, n.ReplicatedAudit)
	}

	// Build core data-plane services.
	n.KV = service.NewKVService(infra.Host, shard.ShardKV, infra.KVOptions...)
	var mvccOpts []service.MVCCKVServiceOption
	if infra.NoRevisionHistory {
		mvccOpts = append(mvccOpts, service.WithoutRevisionHistory())
	}
	n.MVCC = service.NewMVCCKVService(infra.Host, shard.ShardKV, mvccOpts...)
	var adminOpts []service.AdminServiceOption
	if infra.Profile != nil {
		adminOpts = append(adminOpts, service.WithCapabilityProfile(*infra.Profile))
	}
	// The platform's node-keyspace compaction policy is a record in the
	// shared store's compaction table; a shared store with no revision
	// history has none to hold.
	if table, ok := n.MVCC.(service.CompactionStateStore); ok && !infra.NoRevisionHistory {
		adminOpts = append(adminOpts, service.WithNodeCompaction(table))
	}
	if infra.StateMachineFactory != nil {
		adminOpts = append(adminOpts,
			service.WithStateMachineFactory(infra.StateMachineFactory),
			service.WithDefaultShardConfig(infra.DefaultShardConfig))
	}
	// An admin shard start passes the same seal gate as every other start
	// on the node, so a node seal's pause never misses the shard.
	n.Admin = service.NewAdminService(sealGatedAdminHost(infra.Host, infra.ShardPauser), adminOpts...)
	n.Batch = service.NewBatchService(infra.Host, shard.ShardKV, service.WithImportSessionLimits(
		infra.ImportSession.ResolvedMaxSessionBytes(),
		infra.ImportSession.ResolvedMaxChunksPerSession(),
		infra.ImportSession.ResolvedMaxSessionsPerTenant(),
		infra.ImportSession.ResolvedSessionTTLSeconds(),
	))
	n.Transaction = service.NewTransactionService(infra.Host, shard.ShardKV)
	n.Lease = service.NewLeaseService(infra.Host, shard.ShardKV)
	n.Index = service.NewIndexService(infra.Host, shard.ShardKV, service.WithMaxIndexes(infra.Index.MaxIndexes))
	n.TimeSeries = service.NewTimeSeriesService(infra.Host, shard.ShardKV, service.WithMaxMetrics(infra.TimeSeries.MaxMetrics))
	n.Watch = service.NewWatchService(infra.WatchHub)

	lockSvc, err := service.NewLockService(n.Transaction, n.Lease, n.Watch, n.MVCC, log)
	if err != nil {
		return nil, &LockServiceError{Err: err}
	}
	n.Lock = lockSvc

	// SequenceServicer backs Collection's IDStrategyIncrement document IDs
	// with a Raft-replicated compare-and-swap counter (see
	// service.CollectionService.WithSequenceService) instead of the
	// process-local counter that would otherwise restart at 0 on every
	// process restart and diverge across replicas.
	n.Collection = service.NewCollectionServiceWithIndex(n.KV, n.Index).
		WithSequenceService(service.NewSequenceService(n.MVCC, n.Transaction))

	// Cluster operations. Rebalance inspects shard stats and moves shards via
	// the host. Backup snapshots/restores shards via the host's snapshot/export
	// APIs through a host-backed ShardSnapshotProvider. Both are functional only
	// on a clustered Raft host; on the single-node LocalBackend, Rebalance has
	// no peers to balance and Backup reports BackupUnsupportedError per shard.
	// Every replica-set change of a tenant mid volume pool move is refused:
	// the scheduler's filter (below), the rebalancer's MOVE and scale-up
	// read the same move journal through one fence.
	var moveFence service.MoveFence
	if infra.BarrierRegistry != nil {
		moveFence = newMoveFence(infra.BarrierRegistry)
	}
	n.Rebalance = service.NewRebalanceService(infra.Host, service.WithRebalanceMoveFence(moveFence))
	var backupOpts []service.BackupServiceOption
	if infra.BackupSink != nil {
		backupOpts = append(backupOpts, service.WithBackupSink(infra.BackupSink))
	}
	if infra.KeyWrapRegistry != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapRegistry(infra.KeyWrapRegistry))
	}
	if infra.KeyWrapProvider != nil {
		backupOpts = append(backupOpts, service.WithKeyWrapProvider(infra.KeyWrapProvider))
	}
	backupOpts = append(backupOpts,
		service.WithKeyDir(infra.KeyDir),
		service.WithAuditLogger(infra.AuditLogger),
		service.WithAuditFailurePolicy(infra.AuditFailurePolicy),
	)
	backupSvc, err := service.NewBackupService(service.NewHostShardSnapshotProvider(infra.Host), backupOpts...)
	if err != nil {
		return nil, &BackupServiceError{Err: err}
	}
	n.Backup = backupSvc
	// Releases the cached "software" key-wrap provider's *os.Root, if the
	// default registry ever resolved one (service.BackupService.Close).
	// NewBackupService always returns *service.BackupService; the
	// assertion only guards a future BackupServicer implementation this
	// constructor might be changed to return.
	if closer, ok := backupSvc.(*service.BackupService); ok {
		n.addCloser(closer.Close)
	}

	// Auth services (user, role) backed by KV storage.
	//
	// GUARDED: n.Transaction is already built above, unconditionally, so
	// authStore gets kvstore.MultiGuardedBatchKVStore capability at no extra
	// cost — the same shared implementation (ExecuteGuardedBatch) cmd/qrdbd's
	// role/user stores use (go-qrdb#555 owner ruling: every composer that
	// builds these stores gets the guarded adapter). The plain n.User/n.Role
	// built directly over it just below stay sequential; where a
	// StoreResolver is wired further down, the routed services that replace
	// them (role/user.NewRoutingService over authStore) are what use it,
	// committing a
	// system-tenant create atomically once kvstore.ProbeGuardedBatch confirms
	// the state machine can evaluate the batch.
	authStore, err := NewGuardedKVStoreAdapter(n.KV, n.Index, n.Transaction)
	if err != nil {
		return nil, &UserServiceError{Err: err}
	}
	userIDGen, err := nodeUserIDGenerator(infra)
	if err != nil {
		return nil, &UserServiceError{Err: err}
	}
	userOpts, err := UserStoreOptions(infra.MTLSBindingPolicy, log)
	if err != nil {
		return nil, &UserServiceError{Err: err}
	}
	// Every user store below validates written permitted-method policies
	// against THIS node's auth-chain vocabulary.
	userOpts = append(userOpts, user.WithAuthMethodVocabulary(infra.AuthMethodVocabulary))
	// A pending-user TTL waits for every member to carry its record fields.
	userOpts = append(userOpts, user.WithPendingTTLGate(PendingUserTTLRequired(infra.Host)))
	// The pending-user reaper's pending_reaped event (and every other user
	// audit event) reaches the node's audit log on the SDK path too.
	if infra.AuditLogger != nil {
		userOpts = append(userOpts, user.WithAuditLogger(infra.AuditLogger))
	}
	// Bound to the tenant service once that is built, below.
	iamQuota := &identityQuota{}
	userOpts = append(userOpts, user.WithQuota(iamQuota))
	userSvc, err := user.NewStore(authStore, userIDGen, userOpts...)
	if err != nil {
		return nil, &UserServiceError{Err: err}
	}
	n.User = userSvc

	holders, err := user.NewRoleRevoker(userSvc)
	if err != nil {
		return nil, &RoleServiceError{Err: err}
	}
	groupHolders, err := group.NewRoleRevoker(authStore)
	if err != nil {
		return nil, &RoleServiceError{Err: err}
	}
	roleSvc, err := role.NewStore(authStore, role.WithQuota(iamQuota), role.WithHolderRevoker(role.HolderRevokers(holders, groupHolders)))
	if err != nil {
		return nil, &RoleServiceError{Err: err}
	}
	n.Role = roleSvc

	// Database service. Use the caller-supplied manager when available
	// (callers may have run migrations or created databases before calling
	// BuildServices). Otherwise create a fresh manager.
	dbManager := infra.DatabaseManager
	if dbManager == nil {
		dbDefaults := infra.DatabaseDefaults
		if dbDefaults.RunMode == "" {
			dbDefaults.RunMode = database.RunModeForBackend(infra.Backend)
		}
		// Infra carries no storage.objstore section: an "objstore" database
		// is served from the "local" provider under DataDir, sealed under the
		// node encryptor (or one over SealBarrier when only that is given);
		// a barrier-isolated tenant's under its tenant barrier, resolved at
		// each open (the tenant service is built after this Manager).
		dbObjstoreEnc := infra.Encryptor
		if dbObjstoreEnc == nil && infra.SealBarrier != nil {
			dbObjstoreEnc = atrest.New(infra.SealBarrier)
		}
		// Without a barrier registry a barrier-bound tenant's store is
		// refused; a tenant placed on the node key still opens.
		registry := infra.BarrierRegistry
		tenantEnc := NewNodeObjstoreTenantEncryptor(infra.DataDir,
			func() *Node { return n }, func() *seal.BarrierRegistry { return registry })
		dbManager = database.NewManager(log, infra.DataDir, database.WithDefaults(dbDefaults),
			database.WithSealedNode(infra.SealBarrier != nil), database.WithBackendFactory(objstoredb.NewBackendFactory()),
			database.WithObjstoreOpener(NewDatabaseObjstoreOpener(infra.DataDir, qrdbconfig.StorageConfig{},
				func() *atrest.Encryptor { return dbObjstoreEnc }, WithObjstoreTenantEncryptor(tenantEnc))))
		n.addCloser(func() error { return dbManager.Close() })
	}
	n.dbManager = dbManager
	n.homeBackend, n.homeDataDir = infra.Backend, infra.DataDir
	n.homeMaxIndexes = infra.Index.MaxIndexes
	// An isolated tenant's catalog records live in its home, which the
	// system catalog does not list: the catalog pass asks every tenant with
	// a barrier here for its records, and re-runs when one unseals.
	if infra.BarrierRegistry != nil {
		dbManager.SetCatalogTenants(infra.BarrierRegistry.ListTenants)
		n.tenantUnsealed = infra.BarrierRegistry
	}

	// Wire the per-database encryption barrier manager now that the seal
	// subsystem's BarrierRegistry is available (BuildServices runs after the
	// barrier is unsealed), before the catalog is attached and its databases
	// opened below. SetBarrierManager also re-registers the barrier for every
	// already-open database that has one enabled on a dedicated store, for a
	// caller that opened databases before handing the manager over. When
	// infra.BarrierRegistry is nil (seal disabled) no manager is set, so
	// per-database barrier operations correctly fail closed with
	// BarrierManagerNotConfiguredError. Guarded on BarrierManager() == nil so
	// a caller that already wired one explicitly is not clobbered.
	//
	// The manager keeps its barriers in a registry of its own over the system
	// barrier, never in infra.BarrierRegistry's tenant namespace: a database
	// named like a tenant would otherwise resolve to that tenant's barrier.
	if infra.BarrierRegistry != nil && dbManager.BarrierManager() == nil {
		bm, err := database.NewDatabaseBarrierManager(log, infra.BarrierRegistry.SystemBarrier(),
			database.WithBarrierAuditTrail(infra.AuditLogger),
			database.WithBarrierStrategyRegistry(infra.StrategyRegistry))
		if err != nil {
			return nil, &DatabaseBarrierManagerError{Err: err}
		}
		dbManager.SetBarrierManager(bm)
	}
	// The node unseal brings back only the system-managed databases the node
	// seal sealed, and never one whose own cluster seal record refuses it.
	if bm := dbManager.BarrierManager(); bm != nil && infra.ClusterSealer != nil {
		bm.SetUnsealGate(databaseUnsealGate(infra.ClusterSealer))
	}

	// The verifiable-log service routes over the audit logger's resolver
	// (logResolver above): a barrier tenant's logs, entries and sealed
	// signing keys are applied in its home group, under its barrier, and a
	// barrier-enabled database's in that database's own barrier-protected
	// store. A build without the qrdb_vlog tag has no log service, which is
	// not a boot failure.
	logSvc, err := buildLogService(logResolver, auditResolver, dbManager, infra.HeadSignerProvider)
	if err != nil {
		return nil, err
	}
	n.Log = logSvc

	// Replicated placement table (Phase 4c) over the shared system KV, plus the
	// load-aware scheduler over the live cluster topology (host roster +
	// RebalanceService load scoring). These are wired into the DatabaseService
	// so a dedicated-raft database's replica placement is computed and persisted
	// at create time; the store is also exposed on the Node so the daemon can
	// make it the RaftBackendFactory's source of truth.
	// Cluster-migration coordination plane over the same replicated system KV.
	migStore, err := newClusterMigStore(authStore)
	if err != nil {
		return nil, err
	}
	n.ClusterMigStore = migStore

	var placementOpts []service.DatabaseServiceOption
	if feed, ferr := placement.NewStore(newPlacementKV(n.KV, n.Index, n.Watch)); ferr == nil {
		n.PlacementChanges = feed
	}
	// The replica-add fence (go-qrdb#925): every placement write that adds
	// a replica to a tenant, or creates its placement, compares the tenant's
	// volume pool move journal ABSENT in the same guarded batch. The journal
	// (volume.MoveKey) is written raw on this same system shard by the
	// volume catalog's transaction, so a scale-up or rebalance that passed
	// its early MoveFence read before MoveTenant admitted the move either
	// commits first (and the move's resync reads it) or is refused here.
	if store, perr := placement.NewStore(authStore, placement.WithReplicaAddFence(volume.MoveKey, moveJournalReplicaRefusal)); perr == nil {
		n.PlacementStore = store
		var schedOpts []placement.SchedulerOption
		// A host whose groups gate features never has a group placed on a
		// node that cannot apply what the group uses.
		if admitter, ok := infra.Host.(service.ReplicaAdmitter); ok {
			schedOpts = append(schedOpts, placement.WithReplicaFilter(
				func(_ string, shardID uint64, raftAddr string) error {
					return admitter.AdmitReplica(shardID, raftAddr)
				}))
		}
		// Security review item 5: a raft tenant's replica is never placed
		// on a node whose latest health report does not show the
		// tenant's volume pool ready there. ANDed with the feature-gate
		// filter above via WithReplicaFilter, not replacing it. Requires
		// both the replicated catalog (attached to BarrierRegistry
		// before BuildServices runs, same ordering the TenantService's
		// own volume-pool reservation already depends on) and a raft-
		// address-to-node-id snapshot from the composer; either missing
		// leaves this filter un-added, matching every other optional
		// filter here.
		if infra.BarrierRegistry != nil && len(infra.RaftAddrToNodeID) > 0 {
			if volumeSvc, ok := infra.BarrierRegistry.VolumeService(); ok {
				if allocator := infra.BarrierRegistry.VolumeAllocator(); allocator != nil {
					schedOpts = append(schedOpts, placement.WithReplicaFilter(
						newVolumePoolHealthFilter(allocator, volumeSvc, infra.RaftAddrToNodeID,
							func(ctx context.Context) (*quicraft.Membership, error) {
								return infra.Host.SyncGetShardMembership(ctx, shard.ShardKV)
							})))
				}
			}
		}
		// Strict tenant isolation phase 6: an isolated tenant's database
		// groups are placed only on its serving set (its home group's nodes).
		// Both are judged by the strict-isolation activation: until then an
		// isolated tenant is placed nowhere and a strict tenant's create is
		// refused (featuregate.StrictIsolation).
		strictIsolation := strictIsolationRequired(infra.Host)
		schedOpts = append(schedOpts, placement.WithServingSet(service.PlacementServingSet(store, strictIsolation)))
		if scheduler, serr := placement.NewScheduler(service.NewHostTopologyProvider(infra.Host, n.Rebalance, service.WithRosterShard(shard.ShardKV)), schedOpts...); serr == nil {
			placementOpts = []service.DatabaseServiceOption{
				service.WithPlacementStore(store),
				service.WithStrictIsolationGate(strictIsolation),
				service.WithPlacementScheduler(scheduler),
				service.WithDatabaseLogger(log),
				service.WithMoveFence(moveFence),
			}
		}
	}
	// Cluster-wide shard IDs: every raft database create claims its ID from
	// one replicated high-water mark in the system store, once the cluster
	// has activated cluster-shard-ids (see newShardClaimer).
	claimer, err := newShardClaimer(authStore, infra.Host)
	if err != nil {
		return nil, err
	}
	dbManager.SetShardIDClaimer(claimer)

	// Thread the same DatabaseBarrierManager instance dbManager was just
	// wired with into DatabaseService, so SealDatabase/UnsealDatabase/
	// DatabaseBarrierStatus (which read DatabaseService.barrierMgr directly)
	// and Create/Open (which read Manager.barrierMgr) operate against the
	// same seal.BarrierRegistry. Appended to placementOpts so it survives the
	// tenant-quota-opts rebuild below.
	if bm := dbManager.BarrierManager(); bm != nil {
		placementOpts = append(placementOpts, service.WithBarrierManager(bm))
	}
	if infra.ClusterSealer != nil {
		placementOpts = append(placementOpts, service.WithDatabaseClusterSealer(infra.ClusterSealer))
	}
	// Routes an IsolationVolume/IsolationRaft database's DataDir under its
	// tenant's catalog-resolved pool directory; TenantInfo itself carries
	// only the pool NAME (VolumePool), never a resolved path.
	if infra.BarrierRegistry != nil {
		placementOpts = append(placementOpts, service.WithTenantDataRootResolver(infra.BarrierRegistry))
	}

	n.Database = service.NewDatabaseService(dbManager, placementOpts...)
	wireLogReclaimer(n)

	// Vector storage uses the directory when one is available, exactly as
	// before go-qrdb#578; what #578 adds is infra.Backend deciding what
	// happens when NO directory is available, instead of DataDir's
	// emptiness alone deciding everything. A directory, when the caller
	// supplies one, is used for Pebble-backed vector storage regardless of
	// the primary engine's own backend type -- sdk/go/driver/node
	// deliberately roots a memory-backend node's vector store and database
	// catalog in a real directory (its own resolveDataDir doc comment:
	// "the vector store ... [is] file-backed regardless of the KV
	// backend"), and that choice is the caller's to make, not something
	// this function overrides. An EMPTY directory is where the decision
	// actually lives: Backend == database.BackendMemory is the caller's
	// explicit choice to run ephemeral, honoured by MemoryVectorStorage;
	// any other backend with no directory is a configuration mistake, not
	// a request for an ephemeral store, and is refused
	// (EmptyVectorDataDirError) instead of silently handed one anyway.
	//
	// Encryption-at-rest applies only to the Pebble-backed path: there is no
	// file for atrest to wrap when nothing is written to disk.
	var vectorStorage vectorstorage.Storage
	if infra.DataDir == "" && infra.Backend != database.BackendMemory {
		return nil, &EmptyVectorDataDirError{Backend: infra.Backend}
	}
	if infra.DataDir == "" {
		vectorStorage = vectorstorage.NewMemoryVectorStorage()
	} else {
		// Route encryption through the shared Encryptor so vector storage and
		// the MVCC state machine use one code path and one instance. When
		// Infra.Encryptor is nil, derive a no-op Encryptor from SealBarrier
		// for callers that only set that field.
		enc := infra.Encryptor
		if enc == nil {
			enc = atrest.New(infra.SealBarrier)
		}

		vectorDataDir := filepath.Join(infra.DataDir, "vector")
		vectorCfg := vectorstorage.DefaultConfig(vectorDataDir)

		vectorStorageOpts := []vectorstorage.StorageOption{
			vectorstorage.WithEncryptor(enc),
		}
		pebbleVectorStorage, err := vectorstorage.NewPebbleVectorStorage(vectorCfg, logger.NewAdapter(newMinimalLogger(log)), vectorStorageOpts...)
		if err != nil {
			return nil, &VectorStorageError{Err: err}
		}
		vectorStorage = pebbleVectorStorage
	}
	if infra.wrapVectorStorage != nil {
		vectorStorage = infra.wrapVectorStorage(vectorStorage)
	}
	// The node-local store records each namespace it creates in the
	// replicated inventory, so a strict tightening probed on any member
	// sees the vectors every member holds under the node key.
	nodeVectorStorage := vectorStorage
	if n.KV != nil {
		vectorStorage = service.NewInventoriedVectorStorage(vectorStorage, n.KV, resolveReplicaID(infra.ReplicaID))
	}
	vectorLog := logger.NewAdapter(newMinimalLogger(log))
	n.addCloser(func() error { return vectorStorage.Close() })

	// The vector store is node-local, so the service has no raft node to ask
	// whether a record value older binaries cannot read may be written yet;
	// the cluster's feature gates come from the host instead.
	var vectorOpts []service.VectorServiceOption
	switch host := infra.Host.(type) {
	case service.FeatureGatedHost:
		vectorOpts = append(vectorOpts, service.WithFeatureGates(host))
	case dataFeatureRecorder:
		vectorOpts = append(vectorOpts, service.WithFeatureGates(ungatedRecorder{host}))
	}
	vectorSvc, err := service.NewVectorService(
		vectorStorage,
		vectorLog,
		vectorOpts...,
	)
	if err != nil {
		return nil, &VectorServiceError{Err: err}
	}
	// Closers run last-added first, so this runs before the vectorStorage
	// closer above: the service cancels and waits for its async compactions
	// and index rebuilds before the Pebble DB beneath them closes (#1171).
	if closer, ok := vectorSvc.(io.Closer); ok {
		n.addCloser(closer.Close)
	}
	n.Vector = vectorSvc

	// DROP DATABASE reclamation (go-qrdb#412). The manager's own teardown
	// reclaims what a database holds on this node's filesystem; for a
	// shared-store database -- the default shape -- none of its data is
	// there, and before this seam existed the drop orphaned every key it
	// owned. This is the one place the database manager and the data-plane
	// engines meet in EVERY composition that can drop a database (the
	// daemon, the SDK's in-process node, an embedding), which is why it is
	// wired here rather than at a server.
	//
	// It is wired after n.Vector because a vector namespace is part of what a
	// database owns and is not reached by deleting keys.
	systemCompaction, _ := n.MVCC.(service.CompactionStateStore)
	n.KeyspaceReclaim = service.NewKeyspaceReclaimService(service.ReclaimTarget{
		KV:         n.KV,
		Index:      n.Index,
		Vector:     n.Vector,
		Compaction: systemCompaction,
	})
	dbManager.SetKeyspaceReclaimer(n.KeyspaceReclaim)
	// A barrier tenant's database created before its logs had a marker of
	// their own in the home group gets one at its first log write.
	if fenced, ok := n.Log.(interface {
		SetLogFenceInitializer(service.LogFenceInitializer)
	}); ok {
		fenced.SetLogFenceInitializer(n.KeyspaceReclaim)
	}

	// go-qrdb#547's reclaim-job sweeper, over the un-namespaced system store
	// where every pending job's index entry lives. Each job's own store is
	// resolved per entry once the server installs its resolver
	// (server.WithReclaimSweeper). Every composer starts this ONE instance's
	// Run loop (see the ReclaimSweeper field doc comment); none constructs
	// its own.
	n.ReclaimSweeper = service.NewReclaimSweeper(n.MVCC)

	// Embedding and RAG services: constructed only when providers are
	// configured. buildEmbeddingAndRAG is a no-op stub in non-vector builds.
	embSvc, ragSvc, err := buildEmbeddingAndRAG(
		infra.EmbeddingConfig,
		infra.RAGConfig,
		n.Vector,
		n.KV,
		log,
	)
	if err != nil {
		return nil, err
	}
	n.Embedding = embSvc
	n.RAG = ragSvc

	// iamResolver is the tenant store resolver user and role routing use;
	// the group store routes through the same one (nil: no routing).
	var iamResolver tenant.StoreResolver

	// Seal-gated services: only constructed when a barrier is provided.
	if infra.SealBarrier != nil {
		if err := n.buildSealServices(ctx, infra, log, authStore); err != nil {
			return nil, err
		}
		// A Shamir database barrier's holders are enrolled and verified by
		// the same CA and factors as the system and tenant
		// barriers' holders.
		if bm := dbManager.BarrierManager(); bm != nil && n.Ceremony != nil {
			if coreSvc, ok := service.CeremonyServiceCore(n.Ceremony); ok {
				bm.SetHolderDeps(coreSvc.HolderDeps())
			}
		}
		// Tenant storage isolation: when a barrier registry and a barrier-mode
		// tenant service are present, route IAM (user/role) reads and writes
		// through a StoreResolver. Barrier-isolated tenants persist their IAM
		// data via their own TenantBarrier (own DEK + "{tenantID}/" namespace);
		// prefix/system tenants continue to use the shared system store.
		if infra.BarrierRegistry != nil && n.Tenant != nil {
			resolver, err := tenant.NewStoreResolver(authStore, infra.BarrierRegistry, n.Tenant)
			if err != nil {
				return nil, &UserServiceError{Err: err}
			}
			n.StoreResolver = resolver
			// The host seeder writes an isolated tenant's roles to its home
			// store through the same resolver.
			if n.hostRoleSeeder != nil {
				n.hostRoleSeeder.resolver = resolver
			}
			if werr := wireIdentityTeardown(n.Tenant, resolver, infra.AuditLogger); werr != nil {
				return nil, &UserServiceError{Err: werr}
			}
			// An isolated tenant's CA and certificate records follow its
			// identity into its home store.
			if router, ok := n.CertProv.(cert.TenantStoreRouter); ok {
				router.SetStoreResolver(resolver)
			}

			routedUsers, err := user.NewRoutingService(resolver, userIDGen, userOpts...)
			if err != nil {
				return nil, &UserServiceError{Err: err}
			}
			n.User = routedUsers

			routedHolders, err := user.NewRoleRevoker(routedUsers)
			if err != nil {
				return nil, &RoleServiceError{Err: err}
			}
			routedGroupHolders, err := group.NewRoutingRoleRevoker(resolver)
			if err != nil {
				return nil, &RoleServiceError{Err: err}
			}
			routedRoles, err := role.NewRoutingService(resolver, role.WithQuota(iamQuota), role.WithHolderRevoker(role.HolderRevokers(routedHolders, routedGroupHolders)))
			if err != nil {
				return nil, &RoleServiceError{Err: err}
			}
			n.Role = routedRoles
			iamResolver = resolver

			if err := n.buildUserAuthFactorService(ctx, resolver, authStore, infra.AuditLogger, log); err != nil {
				return nil, err
			}
		}
		// Over the FINAL (routed) user and role services; see
		// buildEnrollmentServices.
		n.buildEnrollmentServices(infra, log)
	} else {
		// When the seal subsystem is disabled, wire a KV-backed tenant service
		// so tenant CRUD operates through Raft consensus. Barrier operations
		// on this implementation return ErrBarrierNotEnabled.
		// The fenced adapter carries the transaction plane so CreateTenant can
		// commit a tenant only while its tombstone is absent, atomically.
		kvTenantSvc, err := tenant.NewKVTenantService(&fencedKVStoreAdapter{
			kvStoreAdapter:     &kvStoreAdapter{svc: n.KV, idx: n.Index},
			tx:                 n.Transaction,
			clusterTrustDomain: infra.ClusterTrustDomain,
		}, log)
		if err != nil {
			return nil, &TenantServiceError{Err: err}
		}
		if w, ok := kvTenantSvc.(tenant.UndoWiring); ok {
			w.SetTenantUndoGate(tenantUndoRequired(infra.Host))
			w.SetUndoCleanupRoster(nodeIdentity(infra.Host), undoCleanupRoster(infra.Host))
		}
		if w, ok := kvTenantSvc.(tenant.StrictIsolationWiring); ok {
			w.SetStrictIsolationGate(strictIsolationRequired(infra.Host))
		}
		if w, ok := kvTenantSvc.(tenant.AuthPostureWiring); ok {
			w.SetAuthenticationDisabled(!infra.AuthEnabled)
		}
		if w, ok := kvTenantSvc.(tenant.IsolationFloorWiring); ok {
			w.SetIsolationFloorGate(isolationFloorRequired(infra.Host))
		}
		n.Tenant = kvTenantSvc

		// Barrier protection none is a valid barrier, not an unconfigured
		// one: a node whose composer chose seal.enabled: false serves
		// BarrierStatus (strategy none, unsealed) on every transport and
		// refuses the verbs that would change it. A barrier that was
		// requested but failed to construct also lands here, and is no
		// protection none: it gets no barrier service.
		if !infra.SealEnabled {
			barrierSvc, berr := service.NewSealDisabledBarrierService(ctx)
			if berr != nil {
				return nil, &BarrierServiceError{Err: berr}
			}
			n.Barrier = barrierSvc
		}

		// Route IAM here TOO. Keyspace isolation is not a property of
		// encryption: a node with the seal subsystem off still has tenants,
		// and they are still entitled to separate keyspaces. Leaving n.User
		// and n.Role on the raw authStore in this branch meant every prefix
		// tenant on a seal-disabled node shared one IAM keyspace — the exact
		// exposure #41 closes everywhere else.
		//
		// The resolver takes no barrier registry here. Prefix and system
		// tenants get their confined "{tenant}/" view of the shared store as
		// usual; a dedicated-isolation tenant fails closed with
		// ErrTenantSealed, because without a registry there is no barrier to
		// route it through and serving it from the shared store would hand a
		// tenant that asked for cryptographic isolation an unencrypted
		// keyspace.
		resolver, rerr := tenant.NewStoreResolver(authStore, nil, kvTenantSvc)
		if rerr != nil {
			return nil, &UserServiceError{Err: rerr}
		}
		n.StoreResolver = resolver
		if werr := wireIdentityTeardown(kvTenantSvc, resolver, infra.AuditLogger); werr != nil {
			return nil, &UserServiceError{Err: werr}
		}

		routedUsers, uerr := user.NewRoutingService(resolver, userIDGen, userOpts...)
		if uerr != nil {
			return nil, &UserServiceError{Err: uerr}
		}
		n.User = routedUsers

		routedHolders, rherr := user.NewRoleRevoker(routedUsers)
		if rherr != nil {
			return nil, &RoleServiceError{Err: rherr}
		}
		routedGroupHolders, rgerr := group.NewRoutingRoleRevoker(resolver)
		if rgerr != nil {
			return nil, &RoleServiceError{Err: rgerr}
		}
		routedRoles, roerr := role.NewRoutingService(resolver, role.WithQuota(iamQuota), role.WithHolderRevoker(role.HolderRevokers(routedHolders, routedGroupHolders)))
		if roerr != nil {
			return nil, &RoleServiceError{Err: roerr}
		}
		n.Role = routedRoles
		iamResolver = resolver

		if uafErr := n.buildUserAuthFactorService(ctx, resolver, authStore, infra.AuditLogger, log); uafErr != nil {
			return nil, uafErr
		}
	}

	if err := iamQuota.bind(n.Tenant, log); err != nil {
		return nil, &UserServiceError{Err: err}
	}

	// DELETE TENANT teardown (go-qrdb#413). The tenant service is built above
	// in both branches -- barrier-backed when the seal subsystem is on,
	// KV-backed when it is off -- and both need the same three seams, because
	// keyspace isolation is not a property of encryption and a prefix tenant
	// on a seal-disabled node is exactly the case whose data stayed READABLE
	// after a delete.
	//
	// The reclaimer is the SAME service DROP DATABASE uses. A tenant's
	// keyspace and a database's are the same shapes of key over different
	// scopes, so there is one walk, not two. A tenant's also releases the
	// cluster's records about it (tenantRecordReclaimer).
	if w, ok := n.Tenant.(tenant.TeardownWiring); ok {
		w.SetDatabaseLister(dbManager)
		w.SetKeyspaceReclaimer(n.tenantReclaimer(n.KeyspaceReclaim))
	}

	// A strict tightening -- a tenant's own policy or the cluster floor --
	// must see which of the governed tenants' databases still write the
	// node-keyed WAL, and fails closed without the probe. It is wired here,
	// where the tenant service and the database manager are both built, so
	// it is in place before any composer (qrdbd, the SDK node) writes the
	// FIPS floor or serves a tenant update. The audit resolver reports a
	// governed tenant whose audit chain is on the system shard, under the
	// node key, which a strict tightening refuses as well.
	if w, ok := n.Tenant.(tenant.StrictTighteningWiring); ok {
		// The implicit default database has no catalog record, and the shared
		// system shard serves it under the node key: data a tenant already
		// holds there is on a node-keyed log too.
		var probeOpts []service.NodeKeyLogProbeOption
		if n.KV != nil {
			var readerOpts []service.KVSharedNamespaceReaderOption
			if vectorStorage != nil {
				// Vectors are not KV keys: a tenant holding only embeddings in a
				// shared database is still on the node-keyed log. The probe reads
				// the node-local vector stores, never the service's tenant
				// router: an isolated tenant's vectors live in its tenant-keyed
				// home, not on the node-keyed log. Vector stores are per node,
				// so the probe reads the replicated inventory of every member's
				// store (and this node's own); an inventory read error refuses.
				readerOpts = append(readerOpts, service.WithSharedVectorNamespaces(service.NewVectorInventory(n.KV, nodeVectorStorage)))
			}
			probeOpts = append(probeOpts, service.WithSharedNamespaces(service.NewKVSharedNamespaceReader(n.KV, readerOpts...), SystemDatabase))
			if infra.SharedDatabaseNames != nil {
				probeOpts = append(probeOpts, service.WithSharedNamespaceNames(infra.SharedDatabaseNames))
			}
		}
		w.SetNodeKeyLogProbe(service.NewNodeKeyLogProbe(dbManager, probeOpts...))
		w.SetAuditRouteProbe(auditRoutes)
	}

	// The tenants' enrollment settings ride the same StoreResolver: each
	// tenant's record is in the store that holds its other records.
	if n.StoreResolver != nil {
		enrollment, err := enrollpolicy.NewService(n.StoreResolver, n.Tenant, enrollpolicy.WithAuditLogger(infra.AuditLogger))
		if err != nil {
			return nil, &UserServiceError{Err: err}
		}
		n.TenantEnrollment = enrollment
	}

	// The tenant DEK keyring rides the StoreResolver both branches above
	// build, so it is served whether or not the seal subsystem is enabled.
	// An injected DEKProvider does not need the resolver, so it is served too.
	if n.StoreResolver != nil || infra.DEKProvider != nil {
		dekSvc, err := buildDEKService(n.StoreResolver, infra)
		if err != nil {
			return nil, err
		}
		n.DEK = dekSvc
		// Releases the cached "software" key-wrap provider's *os.Root, if
		// the default registry ever resolved one (service.DEKService.Close),
		// mirroring the identical cleanup for n.Backup just above.
		if closer, ok := dekSvc.(*service.DEKService); ok {
			n.addCloser(closer.Close)
		}
	}

	// The database catalog: every database's record, replicated in the
	// system store and, for a tenant isolated in a home, in that home --
	// routed by the same resolver as the tenant's IAM records. Every
	// database it records is opened here, on every node, so a database
	// created through another node, or before a restart, is served.
	// A database whose backend is not raft is held by the node that creates
	// it, and only that node opens it (OD-2): the catalog records this
	// node's identity on what it creates, and OpenAll below skips what other
	// nodes hold. A standalone node is the only node, and records none.
	if id := nodeIdentity(infra.Host); id != LocalNodeID {
		dbManager.SetLocalNode(id)
	}
	homes, _ := n.StoreResolver.(database.CatalogHomes)
	// The system store is the guarded adapter, so a create numbers and
	// publishes its record in one guarded batch (invariant D3,
	// docs/plans/923.md): no reader ever sees a record whose generation is
	// not yet settled. n.Transaction is built above, unconditionally.
	catalogStore, err := newCatalogStore(n.KV, n.Index, n.Transaction)
	if err != nil {
		return nil, &DatabaseCatalogError{Err: err}
	}
	catalog, err := database.NewKVCatalog(catalogStore, homes)
	if err != nil {
		return nil, &DatabaseCatalogError{Err: err}
	}
	if err := openDatabaseCatalog(ctx, infra.Host, dbManager, catalog); err != nil {
		return nil, err
	}
	// The placement table records no database name (decision S5): both of
	// its readers resolve names from the tenant's own catalog.
	setPlacementNames(n, catalog)

	// ABAC policy documents ride the same StoreResolver.
	if n.StoreResolver != nil {
		policySvc, err := buildPolicyService(n.StoreResolver)
		if err != nil {
			return nil, err
		}
		n.Policy = policySvc
	}

	// Wire tenant-driven quota and entitlement enforcement into the database
	// service now that the tenant service exists. The tenant service is both
	// the quota.QuotaProvider and the quota.EntitlementChecker; CreateForTenant
	// consults them (the entitlement plane first, then the numeric quota plane)
	// before provisioning a tenant-scoped database. System-tenant creates
	// short-circuit ahead of both checks.
	if n.Tenant != nil {
		dbOpts, err := buildDatabaseQuotaOpts(n.Tenant, infra.SealBarrier != nil, log)
		if err != nil {
			return nil, err
		}
		if len(dbOpts) > 0 {
			// Rebuild with both the quota/entitlement options and the placement
			// options so neither set is dropped when the tenant service exists.
			dbOpts = append(dbOpts, placementOpts...)
			n.Database = service.NewDatabaseService(dbManager, dbOpts...)
			wireLogReclaimer(n)
		}
		if err := meterCollections(n, log); err != nil {
			return nil, err
		}
		// dbManager.Open warned for the barrier records it can classify
		// alone; a volume- or raft-isolated tenant's needs the tenant
		// service, which exists only now.
		service.WarnBarriersOffDataPath(ctx, dbManager.List(), n.Tenant, log)
	}

	// An isolated tenant's home group is a placement no DROP DATABASE removes,
	// so DELETE TENANT retires it through the database service -- the one
	// built last above, whichever branch built it.
	if w, ok := n.Tenant.(tenant.TeardownWiring); ok {
		if r, ok := n.Database.(tenant.HomeRetirer); ok {
			w.SetHomeRetirer(r)
		}
	}

	// DELETE TENANT releases the log service's standalone barrier store for
	// the tenant, so tenant churn does not grow it until shutdown.
	wireTenantLogsCloser(n.Tenant, n.Log)

	// The vector namespace create guard (validateTenantCreate) reads the
	// cluster-wide isolation floor; n.Tenant is the reader, and it exists
	// only now, after n.Vector was already built above. This replaces the
	// old boot-time tenant.strict_isolation config bool: the guard now
	// tracks the real, live setting rather than a snapshot taken before the
	// tenant service existed.
	if reader, ok := n.Tenant.(tenant.ClusterIsolationPolicyReader); ok {
		if v, ok := n.Vector.(interface {
			SetClusterIsolationPolicyReader(tenant.ClusterIsolationPolicyReader)
		}); ok {
			v.SetClusterIsolationPolicyReader(reader)
		}
	}
	if err := attachVectorTenantHomes(n); err != nil {
		return nil, err
	}
	wireBackupStrictShards(n)

	// infra.SealEnabled is the composer's own seal.enabled config decision,
	// read BEFORE it attempted to build a barrier -- NOT an inference from
	// SealBarrier's nilness, which a failed passphrase/Shamir/strategy
	// construction also produces and which is a distinct failure, not an
	// operator's choice to run without encryption (that failure is the
	// composer's own responsibility to report). Requiring SealBarrier to
	// ALSO be nil is a deliberate second belt: a composer that supplies a
	// real barrier without yet knowing about SealEnabled (an older call
	// site, a test fixture) must not be accused of running one it doesn't
	// have -- a false positive here wrongly tells an operator their data is
	// unencrypted, which is worse than the false negative of an omitted
	// warning from a call site whose barrier construction failed AND whose
	// composer forgot to report it. This is the single place both the
	// daemon (cmd/qrdbd) and the embedded SDK node (sdk/go/node) funnel
	// through on every successful boot path, sealed or not, so logging here
	// -- rather than in each caller, and only once THIS function's own
	// construction has fully succeeded -- guarantees the warning fires
	// exactly once per node start regardless of composer, and never for a
	// node whose service graph failed to build here. It does not cover a
	// later failure elsewhere in the boot sequence (server.New, transport
	// listen, etc.), which BuildServices cannot see. Wording mirrors
	// go-quicraft's own "strategy none" WARN so an operator sees the same
	// fact whether the barrier exists-but-does-nothing or does not exist at
	// all.
	//
	// There is no live command, and no safe in-place flag flip, that adds
	// encryption to a deployment that ran this way: enable-encryption
	// re-encodes files that are already in qrdb's encrypted-file format, and
	// this deployment's files were never written in that format at all.
	// Simply setting seal.enabled: true and restarting does NOT encrypt
	// existing data -- the encrypting filesystem passes pre-existing
	// plaintext files through unmodified on read and can fail outright
	// (encfs: invalid header) the first time a file is reopened for
	// writing, which can wedge the boot. The hint therefore does not name a
	// procedure to run in place; the supported path is a new node/tenant
	// provisioned with seal.enabled: true, with data moved into it through
	// backup/restore or an application-level re-seed (see
	// docs/barrier-seal/user.md).
	// IAM groups (go-qrdb#1651): routed per tenant through the resolver
	// user and role routing use, so a dedicated-isolation tenant's groups
	// live inside its barrier and a sealed tenant's fail closed; without
	// routing, one store over the auth store, its records keyed by tenant.
	// Membership lives on the (final, possibly routed) user record and the
	// group's roles are checked against the role service.
	groupMembers, err := user.NewGroupMembership(n.User)
	if err != nil {
		return nil, &GroupServiceError{Err: err}
	}
	groupOpts := []group.Option{group.WithRoleLookup(n.Role), group.WithMemberRevoker(groupMembers)}
	var groupSvc group.GroupServicer
	if iamResolver != nil {
		groupSvc, err = group.NewRoutingService(iamResolver, groupOpts...)
	} else {
		groupSvc, err = group.NewStore(authStore, groupOpts...)
	}
	if err != nil {
		return nil, &GroupServiceError{Err: err}
	}
	n.Group = groupSvc

	if !infra.SealEnabled && infra.SealBarrier == nil {
		log.Warn("qrdb/seal: seal disabled; at-rest data is stored in plaintext",
			"hint", "encryption cannot be added in place; provision a new node/tenant with seal.enabled: true and migrate data via backup/restore")
	}

	// A standalone node serves every tenant barrier. A clustered node starts
	// its watcher over the placement table once its tenants' Raft groups are
	// composed (ComposeRaftTenantCluster).
	if standaloneHost(infra.Host) {
		if err := startLocalBarrierInitWatcher(n, log); err != nil {
			log.Warn("barrier init: watcher not started; this node initializes no tenant barrier from its owner's statement",
				slog.Any("error", err))
		}
	}

	return n, nil
}

// infraClock returns the node's injected clock, or the real one when the
// composer supplied none.
func infraClock(infra Infra) clock.Clock {
	if infra.Clock == nil {
		return clock.Real()
	}
	return infra.Clock
}

// buildLogService builds the verifiable-log service over the audit resolver
// and the node's databases with the composer's head-signer provider; a nil
// provider is the software default. It returns a nil service and no error when
// the build does not carry the qrdb_vlog tag.
func buildLogService(resolver, audit service.AuditShardResolver, databases service.LogDatabaseLookup, signers vlog.HeadSignerProvider) (service.LogService, error) {
	svc, err := service.NewLogService(service.LogServiceConfig{Resolver: resolver, AuditResolver: audit, Databases: databases, Signers: signers})
	var notCompiled *vlog.NotCompiledError
	if errors.As(err, &notCompiled) {
		return nil, nil
	}
	return svc, err
}

// wireLogReclaimer hands n.Database the verifiable-log service, so a dropped
// database's logs are deleted and a database later created under the same
// name starts with none. A build without the verifiable log has nothing to
// reclaim.
func wireLogReclaimer(n *Node) {
	db, ok := n.Database.(interface{ SetLogReclaimer(service.LogReclaimer) })
	if !ok {
		return
	}
	if r, ok := n.Log.(service.LogReclaimer); ok {
		db.SetLogReclaimer(r)
	}
}

// tenantLogsForgetter is the log service's tenant eviction
// (service.logService.ForgetTenantLogs).
type tenantLogsForgetter interface {
	ForgetTenantLogs(tenantID string)
}

// tenantLogsCloser is the tenant runtime closer that runs the closer wired
// before it (nil runs none) and then evicts the tenant's log state. The
// eviction cannot fail.
type tenantLogsCloser struct {
	prior tenant.TenantRuntimeCloser
	logs  tenantLogsForgetter
}

var _ tenant.TenantRuntimeCloser = (*tenantLogsCloser)(nil)

// CloseTenantRuntime implements tenant.TenantRuntimeCloser.
func (c *tenantLogsCloser) CloseTenantRuntime(ctx context.Context, tenantID string) error {
	if c.prior != nil {
		if err := c.prior.CloseTenantRuntime(ctx, tenantID); err != nil {
			return err
		}
	}
	c.logs.ForgetTenantLogs(tenantID)
	return nil
}

// wireTenantLogsCloser chains the log service's tenant eviction onto the
// tenant service's runtime closer, keeping any closer already wired. A
// tenant service without the wiring surface, or a log service without the
// eviction, is left alone. server.WireTenantRuntimeCloser, run later, keeps
// this closer as its next.
func wireTenantLogsCloser(svc tenant.TenantServicer, logs service.LogService) {
	forgetter, ok := logs.(tenantLogsForgetter)
	if !ok {
		return
	}
	w, ok := svc.(tenant.ResidueWiring)
	if !ok {
		return
	}
	g, ok := svc.(interface {
		TenantRuntimeCloser() tenant.TenantRuntimeCloser
	})
	if !ok {
		return
	}
	w.SetTenantRuntimeCloser(&tenantLogsCloser{prior: g.TenantRuntimeCloser(), logs: forgetter})
}

// wireBackupStrictShards gives the platform backup service the resolver
// naming the strict tenants' home shards (DS-11434, #1576): a platform
// (operator-keyed) backup leaves them out when it lists shards and refuses
// a request that names one. It runs once n.PlacementStore and n.Tenant are
// final. A node missing either still gets the resolver, which then refuses
// every platform backup (StrictShardResolverUnwiredError): without the
// placement table or the tenant service the node cannot tell which shards
// are strict, so it reads none.
func wireBackupStrictShards(n *Node) {
	b, ok := n.Backup.(*service.BackupService)
	if !ok {
		return
	}
	var tenants service.TenantInfoLookup
	var floor tenant.ClusterIsolationPolicyReader
	if n.Tenant != nil {
		tenants = n.Tenant
		if r, ok := n.Tenant.(tenant.ClusterIsolationPolicyReader); ok {
			floor = r
		}
	}
	b.SetStrictShardResolver(service.NewPlacementStrictShards(n.PlacementStore, tenants, floor))
}

// buildDEKService builds the tenant DEK service. A non-nil infra.DEKProvider
// is the composer's dek.Provider seam and is served as is; otherwise the
// software dek.Keyring is built over resolver, wrapping under the key-wrap
// registry or provider, key directory, provider ID and key reference infra
// carries.
func buildDEKService(resolver tenant.StoreResolver, infra Infra) (service.DEKServicer, error) {
	audited := service.WithDEKAudit(infra.AuditLogger, infra.AuditFailurePolicy)
	if infra.DEKProvider != nil {
		// A composer's device holds its own keys: the key directory, the
		// key-wrap provider ID and the key reference configure the software
		// keyring only, so none of them reaches the device.
		svc, err := service.NewDEKService(infra.DEKProvider, audited)
		if err != nil {
			return nil, &DEKServiceError{Err: err}
		}
		return svc, nil
	}
	opts := []dek.KeyringOption{}
	if infra.KeyWrapRegistry != nil {
		// A shared registry is already populated with whatever extras its
		// composer (or the Backup service, built just above, which
		// applies KeyWrapProvider to this SAME registry first) wants --
		// registering KeyWrapProvider into it a second time here would
		// collide. WithKeyWrapProvider's own doc comment reserves it for
		// "no registry of its own"; a shared registry already covers it.
		opts = append(opts, dek.WithKeyWrapRegistry(infra.KeyWrapRegistry))
	} else if infra.KeyWrapProvider != nil {
		opts = append(opts, dek.WithKeyWrapProvider(infra.KeyWrapProvider))
	}
	opts = append(opts, dek.WithKeyDir(infra.DEKKeyDir))
	// Unset, the keyring keeps its defaults: the built-in "software"
	// provider, and the tenant ID as the key reference.
	if infra.DEKProviderID != "" {
		opts = append(opts, dek.WithProviderID(infra.DEKProviderID))
	}
	if infra.DEKKeyRef != nil {
		opts = append(opts, dek.WithKeyRef(infra.DEKKeyRef))
	}
	keyring, err := dek.NewKeyring(resolver, opts...)
	if err != nil {
		return nil, &DEKServiceError{Err: err}
	}
	svc, err := service.NewDEKService(keyring, audited)
	if err != nil {
		return nil, &DEKServiceError{Err: err}
	}
	return svc, nil
}

// buildPolicyService builds the tenant-scoped ABAC policy store over
// resolver.
func buildPolicyService(resolver tenant.StoreResolver) (service.PolicyServicer, error) {
	svc, err := service.NewPolicyService(resolver)
	if err != nil {
		return nil, &PolicyServiceError{Err: err}
	}
	return svc, nil
}

// meterCollections holds the node's own collection service to the tenant's
// collection limit. The service registry meters the ones it builds itself;
// this one keys straight into the node's store, where a collection names no
// tenant, so it counts the creates it makes and no earlier collection.
func meterCollections(n *Node, log *slog.Logger) error {
	collections, ok := n.Collection.(*service.CollectionService)
	if !ok {
		return nil
	}
	provider, ok := n.Tenant.(quota.QuotaProvider)
	if !ok {
		return nil
	}
	usage, ok := n.Tenant.(service.QuotaUsageRecorder)
	if !ok {
		return nil
	}
	checker, err := quota.NewService(provider, log)
	if err != nil {
		return err
	}
	checker.RegisterCounter(quota.ResourceCollections, func(ctx context.Context, tenantID string) (int64, error) {
		return n.Tenant.GetQuotaUsage(ctx, tenantID, quota.ResourceCollections)
	})
	if err := checker.RequireCounters(quota.ResourceCollections); err != nil {
		return err
	}
	collections.WithCollectionQuotaChecker(checker).WithCollectionQuotaUsage(usage, nil)
	return nil
}

// buildDatabaseQuotaOpts derives the DatabaseService options that wire the
// tenant service's quota and entitlement enforcement. Returns nil when the
// tenant service is not a QuotaProvider (no enforcement possible).
//
// entitlements also holds creates to the tenant's plan. A node without a seal
// passes false: it enforces the numeric limits only.
func buildDatabaseQuotaOpts(tenantSvc tenant.TenantServicer, entitlements bool, log *slog.Logger) ([]service.DatabaseServiceOption, error) {
	provider, ok := tenantSvc.(quota.QuotaProvider)
	if !ok {
		return nil, nil
	}
	quotaSvc, err := quota.NewService(provider, log)
	if err != nil {
		return nil, err
	}
	// Current-usage counters read the persisted per-tenant usage record.
	for _, resource := range []quota.Resource{
		quota.ResourceDatabases,
		quota.ResourceRaftGroups,
		quota.ResourceTotalReplicas,
		quota.ResourceDedicatedWALGroups,
		quota.ResourceSQLiteDatabases,
	} {
		quotaSvc.RegisterCounter(resource, func(ctx context.Context, tenantID string) (int64, error) {
			return tenantSvc.GetQuotaUsage(ctx, tenantID, resource)
		})
	}
	// ResourceReplicasPerGroup is a per-group cap evaluated against a zero
	// current usage; the counter always reports zero so a CheckN reduces to
	// "requested replicas <= MaxReplicasPerGroup".
	quotaSvc.RegisterCounter(quota.ResourceReplicasPerGroup, func(ctx context.Context, tenantID string) (int64, error) {
		return 0, nil
	})
	if err := quotaSvc.RequireCounters(service.DatabaseQuotaResources()...); err != nil {
		return nil, err
	}
	opts := []service.DatabaseServiceOption{service.WithQuotaChecker(quotaSvc)}
	if ec, ok := tenantSvc.(quota.EntitlementChecker); ok && entitlements {
		opts = append(opts, service.WithEntitlementChecker(ec))
	}
	// Route IsolationVolume database storage under the tenant's DataRoot.
	if lookup, ok := tenantSvc.(service.TenantInfoLookup); ok {
		opts = append(opts, service.WithTenantInfoLookup(lookup))
	}
	// The cluster isolation floor makes every isolated tenant strict
	// (phase 5 G1: a strict tenant's databases need a dedicated WAL).
	if reader, ok := tenantSvc.(tenant.ClusterIsolationPolicyReader); ok {
		opts = append(opts, service.WithDatabaseIsolationPolicyReader(reader))
	}
	// Record per-database usage, so the database, raft-group, replica and
	// dedicated-WAL limits hold.
	if rec, ok := tenantSvc.(service.QuotaUsageRecorder); ok {
		opts = append(opts, service.WithQuotaUsageRecorder(rec))
	}
	return opts, nil
}

// identityQuota holds a tenant's users and roles to their limits. The stores
// that use it are built before the tenant service, so it enforces from bind on.
type identityQuota struct {
	checker quota.Checker
	usage   service.QuotaUsageRecorder
	log     *slog.Logger

	// owed holds the units whose return failed. They stay counted until the
	// next reservation of the same tenant and resource returns them.
	mu   sync.Mutex
	owed map[quotaUnit]*owedUnits
}

// quotaUnit names the counter a unit is taken from.
type quotaUnit struct {
	tenantID string
	resource quota.Resource
}

// owedUnits is how many units one counter is still to be lowered by.
type owedUnits struct {
	n int64 // guarded by identityQuota.mu

	// returning is held while the units are returned, so that a create
	// arriving meanwhile waits for the lowered counter.
	returning chan struct{}
}

// IdentityQuotaOptions returns the store options that hold the tenants of
// tenantSvc to their user and role limits.
func IdentityQuotaOptions(tenantSvc tenant.TenantServicer, log *slog.Logger) (user.Option, role.Option, error) {
	q := &identityQuota{}
	if err := q.bind(tenantSvc, log); err != nil {
		return nil, nil, err
	}
	return user.WithQuota(q), role.WithQuota(q), nil
}

// bind sets the tenant service whose records hold the limits and the usage.
// One that reports no quotas leaves users and roles unmetered.
func (q *identityQuota) bind(tenantSvc tenant.TenantServicer, log *slog.Logger) error {
	provider, ok := tenantSvc.(quota.QuotaProvider)
	if !ok {
		return nil
	}
	quotaSvc, err := quota.NewService(provider, log)
	if err != nil {
		return err
	}
	for _, resource := range []quota.Resource{quota.ResourceUsers, quota.ResourceRoles} {
		quotaSvc.RegisterCounter(resource, func(ctx context.Context, tenantID string) (int64, error) {
			return tenantSvc.GetQuotaUsage(ctx, tenantID, resource)
		})
	}
	if err := quotaSvc.RequireCounters(quota.ResourceUsers, quota.ResourceRoles); err != nil {
		return err
	}
	if log == nil {
		log = slog.Default()
	}
	q.checker, q.usage, q.log = quotaSvc, tenantSvc, log
	return nil
}

// Reserve takes one unit of resource from tenantID's quota. The objects the
// tenant already holds are counted first, and the limit is checked again in
// the swap of the tenant record, so concurrent creates cannot share a slot.
func (q *identityQuota) Reserve(ctx context.Context, tenantID string, resource quota.Resource, held func(context.Context) (int64, error)) error {
	if q.checker == nil {
		return nil
	}
	q.returnOwed(ctx, quotaUnit{tenantID: tenantID, resource: resource})
	err := q.reserve(ctx, tenantID, resource, held)
	if exceeded, ok := errors.AsType[*tenant.QuotaExceededError](err); ok {
		return &quota.ExceededError{TenantID: tenantID, Resource: resource, Current: exceeded.Current, Limit: exceeded.Limit}
	}
	// A tenant without a record, as the system tenant on a node without a
	// seal, has nowhere to set a limit.
	if errors.Is(err, tenant.ErrTenantNotFound) {
		return nil
	}
	return err
}

func (q *identityQuota) reserve(ctx context.Context, tenantID string, resource quota.Resource, held func(context.Context) (int64, error)) error {
	if counter, ok := q.usage.(interface {
		CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error
	}); ok {
		if err := counter.CountQuotaUsage(ctx, tenantID, resource, held); err != nil {
			return err
		}
	}
	if err := q.checker.Check(ctx, tenantID, resource); err != nil {
		return err
	}
	_, err := q.usage.IncrementQuotaUsage(ctx, tenantID, resource, 1)
	return err
}

// Release gives one unit back, under a context detached from the caller's: a
// create that failed because its deadline expired still returns its slot. A
// unit whose return fails is owed until the next Reserve.
func (q *identityQuota) Release(ctx context.Context, tenantID string, resource quota.Resource) {
	if q.usage == nil {
		return
	}
	rctx, cancel := database.DropRollbackContext(ctx)
	defer cancel()
	unit := quotaUnit{tenantID: tenantID, resource: resource}
	if q.giveBack(rctx, unit, 1) {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.owed[unit] == nil {
		if q.owed == nil {
			q.owed = map[quotaUnit]*owedUnits{}
		}
		q.owed[unit] = &owedUnits{returning: make(chan struct{}, 1)}
	}
	q.owed[unit].n++
}

// returnOwed lowers unit's counter by the units whose return failed before.
// When that fails again they stay owed and the counter stays too high: a
// create may then be refused below the limit, but none passes beyond it.
func (q *identityQuota) returnOwed(ctx context.Context, unit quotaUnit) {
	q.mu.Lock()
	owed := q.owed[unit]
	settled := owed == nil || owed.n == 0
	q.mu.Unlock()
	if settled {
		return
	}
	select {
	case owed.returning <- struct{}{}:
		defer func() { <-owed.returning }()
	case <-ctx.Done():
		return
	}
	q.mu.Lock()
	n := owed.n
	q.mu.Unlock()
	if n == 0 || !q.giveBack(ctx, unit, n) {
		return
	}
	q.mu.Lock()
	owed.n -= n
	q.mu.Unlock()
}

// giveBack lowers unit's counter by n, and logs and reports a failure to. A
// tenant without a record has no counter to lower.
func (q *identityQuota) giveBack(ctx context.Context, unit quotaUnit, n int64) bool {
	_, err := q.usage.DecrementQuotaUsage(ctx, unit.tenantID, unit.resource, n)
	if err == nil || errors.Is(err, tenant.ErrTenantNotFound) {
		return true
	}
	q.log.Warn("quota units not returned, retrying before the tenant's next create",
		"tenant_id", unit.tenantID, "resource", unit.resource.String(), "units", n, "error", err)
	return false
}

// credentialServiceOptions binds the barrier registry, when the node has one,
// as the lookup through which a tenant caller reaches its own named-credential
// store. A nil registry stays unbound rather than becoming a non-nil
// interface holding a nil pointer.
func credentialServiceOptions(infra Infra) []service.CredentialServiceOption {
	if infra.BarrierRegistry == nil {
		return nil
	}
	return []service.CredentialServiceOption{service.WithCredentialTenantBarriers(infra.BarrierRegistry)}
}

// credentialStoreOnDataPlane reports whether the data plane infra describes
// can hold the credential records: it must keep them encrypted at rest and
// across a restart. Only a caller that names a persistent engine (pebble,
// file or raft) and passes an enabled at-rest Encryptor (one bound to a
// barrier) for those engines to write through proves both. An objstore backend
// is not admitted: its store seals what it writes under the node encryptor
// (newObjstoreLSMStorage), but the credential records are not placed in a
// bucket, so they stay under the system seal barrier. A memory backend keeps
// nothing across a restart, and a caller
// that names no backend or passes no Encryptor (the desktop embedded binding
// opens plaintext Pebble or file storage and an unencrypted Raft node) proves
// neither, so binding any of them would lose a credential's confidentiality
// or the credential itself (legacy migration deletes the barrier originals
// once copied).
func credentialStoreOnDataPlane(infra Infra) bool {
	if !infra.Encryptor.Enabled() || infra.StoreBackendUnproven {
		return false
	}
	switch infra.Backend {
	case database.BackendPebble, database.BackendFile, database.BackendRaft:
		return true
	default:
		return false
	}
}

// credentialStoreKeptOnUnprovenDataPlane reports whether the data plane
// would hold the barrier credential strategy's records but for
// StoreBackendUnproven: an encrypting node over a composer's factory store
// whose backend nothing proves. buildSealServices then keeps the data plane
// as the credential store only when it already holds credential records.
func credentialStoreKeptOnUnprovenDataPlane(infra Infra) bool {
	if !infra.StoreBackendUnproven || infra.SealBarrier == nil {
		return false
	}
	proven := infra
	proven.StoreBackendUnproven = false
	return credentialStoreOnDataPlane(proven)
}

// sealGatedStore is the credential store bound on a data plane that
// encrypts at rest: its records live on the node's KV, but every access
// keeps the system seal barrier's own sealed-state check, exactly as
// StorageBarrier's Get, Put and List refuse a sealed barrier with
// seal.ErrSealed. Sealing neither closes the data plane nor makes an
// ordinary KV read fail (a Pebble read ignores its SealWatch), so without
// this gate a sealed node would still return a credential's current and
// retained values through the credential verbs.
type sealGatedStore struct {
	credentials.Store
	barrier *seal.StorageBarrier
}

// open reports seal.ErrSealed while the system barrier is sealed.
func (s sealGatedStore) open() error {
	if s.barrier.IsSealed() {
		return seal.ErrSealed
	}
	return nil
}

func (s sealGatedStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.open(); err != nil {
		return nil, err
	}
	b, err := s.Store.Get(ctx, key)
	// A seal that lands while the read is in flight withholds the bytes:
	// the gate holds through the read, not only at its admission.
	if sealErr := s.open(); sealErr != nil {
		clear(b)
		return nil, sealErr
	}
	return b, err
}

func (s sealGatedStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.open(); err != nil {
		return err
	}
	return s.Store.Put(ctx, key, value)
}

func (s sealGatedStore) Delete(ctx context.Context, key string) error {
	if err := s.open(); err != nil {
		return err
	}
	return s.Store.Delete(ctx, key)
}

func (s sealGatedStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := s.open(); err != nil {
		return nil, err
	}
	keys, err := s.Store.List(ctx, prefix)
	if sealErr := s.open(); sealErr != nil {
		return nil, sealErr
	}
	return keys, err
}

func (s sealGatedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.PutIfAbsent(ctx, key, value)
}

func (s sealGatedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.CompareAndSwap(ctx, key, expected, next)
}

func (s sealGatedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := s.open(); err != nil {
		return false, err
	}
	return s.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

// IsSealed reports the system barrier's seal state, so a credential
// backend that opens its own store keeps this gate.
func (s sealGatedStore) IsSealed() bool {
	return s.barrier.IsSealed()
}

// HasGuardedBatch reports what the credential store under the seal gate
// reports (kvstore.GuardedBatchReporter).
func (s sealGatedStore) HasGuardedBatch() bool {
	return kvstore.HasGuardedBatch(s.Store)
}

// buildSealServices constructs the security services that depend on the
// seal barrier: BarrierService, CredentialService, CeremonyService,
// TenantService, and CertProvider.
func (n *Node) buildSealServices(ctx context.Context, infra Infra, log *slog.Logger, authStore kvstore.KVStore) error {
	if infra.CredentialCoreSvc != nil {
		// One credential store per cluster (docs/credentials/architecture.md,
		// "Storage"): the barrier strategy's records live on the system
		// shard's replicated KV, and its conditional writes are Raft
		// transactions, so a policy, claim or version written on one node is
		// the same record on every node.
		//
		// The records are written to the data plane as they are, so the
		// data plane must encrypt at rest and survive a restart. A
		// standalone objstore backend is not admitted (its records would
		// sit in a bucket), a memory backend
		// does not persist, and a caller that names no backend or passes no
		// Encryptor proves neither (credentialStoreOnDataPlane), so on any
		// of them the system seal barrier, which
		// encrypts every record it stores on its own durable store, is
		// bound as the credential store instead. On a data plane that does
		// encrypt at rest, the KV store is gated on the system barrier
		// (sealGatedStore), so a sealed node refuses every credential read.
		//
		// The manual strategy keeps its credentials in protected memory
		// and writes nothing to the data plane, so it binds no store and
		// starts on any backend.
		if infra.CredentialCoreSvc.Strategy() == credentials.StrategyBarrier {
			// The sealed value format is written once every member reads it.
			infra.CredentialCoreSvc.SetSealedFormatGate(CredentialSealedFormatRequired(infra.Host))
			var credStore credentials.Store = kvSealBackend{KVStore: newKVStoreAdapter(n.KV, n.Index), tx: n.Transaction}
			onDataPlane := credentialStoreOnDataPlane(infra)
			if !onDataPlane && credentialStoreKeptOnUnprovenDataPlane(infra) {
				// A factory store nothing proves durable never receives
				// records moved off the barrier, but one an earlier build
				// already bound as the credential store keeps that binding:
				// switching to the barrier would hide the credentials and
				// rotation policies it holds.
				held, err := credentials.HoldsRecords(ctx, sealGatedStore{Store: credStore, barrier: infra.SealBarrier})
				if err != nil {
					return err
				}
				onDataPlane = held
			}
			switch {
			case !onDataPlane:
				if infra.SealBarrier == nil {
					return &NilSealBarrierError{}
				}
				if err := infra.CredentialCoreSvc.BindStore(ctx, infra.SealBarrier); err != nil {
					return err
				}
			case infra.SealBarrier != nil:
				// An earlier build of this node may have fallen back to the
				// seal barrier: its credentials, rotation policies and
				// history move onto the data plane before the switch, even
				// when the core's node-local migration already ran.
				credStore = sealGatedStore{Store: credStore, barrier: infra.SealBarrier}
				if err := infra.CredentialCoreSvc.BindStoreFrom(ctx, credStore, infra.SealBarrier); err != nil {
					return err
				}
			default:
				if err := infra.CredentialCoreSvc.BindStore(ctx, credStore); err != nil {
					return err
				}
			}
		}
		n.Credential = service.NewCredentialService(infra.CredentialCoreSvc, credentialServiceOptions(infra)...)
		n.credentialCore = infra.CredentialCoreSvc

		ceremonyCoreSvc, err := ceremonyService(infra, log)
		if err != nil {
			return err
		}
		n.Ceremony = service.NewCeremonyService(ceremonyCoreSvc)
		n.Barrier = service.NewBarrierServiceWithCeremony(infra.SealBarrier, ceremonyCoreSvc, n.barrierServiceOpts(infra)...)
	} else {
		n.Barrier = service.NewBarrierService(infra.SealBarrier, n.barrierServiceOpts(infra)...)
	}

	// The node unseal brings back only the system-managed tenants the node
	// seal sealed, and never one whose own cluster seal record refuses it.
	if infra.BarrierRegistry != nil && infra.ClusterSealer != nil {
		sealer := infra.ClusterSealer
		infra.BarrierRegistry.Attach(seal.WithTenantUnsealGate(func(tenantID string) bool {
			return sealer.Refuses(clusterseal.TenantBarrier(tenantID))
		}))
	}

	if infra.BarrierRegistry != nil {
		// CertProvider uses the KV service as its underlying store and the
		// barrier for transparent encryption of certificate material,
		// unless infra.CertKeyProviderFactory replaces Key B's key material
		// entirely.
		//
		// GUARDED: n.Transaction is already built above, unconditionally (see
		// authStore), so certStore gets kvstore.MultiGuardedBatchKVStore
		// capability at no extra cost -- the built-in cakey.SoftwareProvider
		// behind ClusterCAProv, below, requires it to write its key and
		// certificate records together in one atomic batch.
		certStore, err := NewGuardedKVStoreAdapter(n.KV, n.Index, n.Transaction)
		if err != nil {
			return &CertStoreError{Err: err}
		}
		n.ClientTrustChanges = &trustanchor.Changes{}
		if infra.CertProvider != nil {
			n.CertProv = infra.CertProvider
		} else {
			certOpts := []cert.ProviderOption{
				cert.WithTrustDomain(infra.ClusterTrustDomain),
				cert.WithNewCAHook(n.ClientTrustChanges.Notify),
				// The CA a certificate is about to be signed under is
				// committed: the wired pool trusts it before the signing
				// call (a tenant create's first admin) answers.
				cert.WithHeldCAObserver(n.admitClientTrustCA),
				// certs:revoke has no single caller every transport funnels
				// through the way certs:issue/certs:enroll go through
				// CertEnrollmentService, so its own audit trail (cert.revoke)
				// belongs here, in the provider every transport's handler
				// calls directly.
				cert.WithAuditLogger(infra.AuditLogger),
			}
			if infra.CertKeyProviderFactory != nil {
				certOpts = append(certOpts, cert.WithKeyProviderFactory(infra.CertKeyProviderFactory))
			}
			// n.Watch is already live (set above, unconditionally on
			// infra.WatchHub): wiring it here only enables
			// DefaultCertProvider.WatchForDeletions, which starts nothing by
			// itself. Every composer calls StartNodeWatchers,
			// below, once, with its own long-lived background context, after
			// BuildServices returns.
			certOpts = append(certOpts, cert.WithWatchService(n.Watch))
			n.CertProv = cert.NewDefaultProvider(certStore, infra.SealBarrier, certOpts...)
		}

		// Cluster CA (Key A): an injected provider replaces the built-in one
		// entirely. Otherwise the built-in cakey.SoftwareProvider is
		// constructed to ADOPT in-memory key material this boot's caller
		// holds -- the bootstrap crash window, generated before any store
		// existed on the node that is bootstrapping the cluster -- or,
		// when the caller holds none, to behave exactly like CertProv (Key
		// B): generate on first use when the store is empty, load when it
		// is not. Every ordinary caller of BuildServices (standalone mode,
		// the SDK, tests) supplies no material at all. Only cmd/qrdbd's
		// Raft-mode bootstrap supplies material, and only while its local
		// ca-key.pem cache still exists; it deletes that cache ONLY after
		// confirming persistence, so "no material AND an empty store"
		// cannot arise from a prior successful boot -- see
		// docs/certificate-authority/architecture.md, "Bootstrap crash
		// window".
		//
		// Construction performs NO I/O: adoption/initialization is lazy,
		// deferred to first Signer/Certificate use. The replicated store is
		// not yet readable immediately after BuildServices runs in Raft
		// mode -- the shard has no leader yet -- so reading it here would
		// race that window on every single boot, not only the bootstrap one.
		switch {
		case infra.ClusterCAKeyProvider != nil:
			n.ClusterCAProv = infra.ClusterCAKeyProvider
		case infra.NoClusterCAKey:
			// This node has no cluster CA key, by the operator's choice,
			// and none is injected: leave ClusterCAProv nil rather than
			// stand up a built-in provider that would generate (and
			// persist) a self-issued Key A nobody asked for. See
			// Infra.NoClusterCAKey.
		default:
			n.ClusterCAProv = clusterca.NewProvider(certStore, infra.SealBarrier,
				cakey.WithAdoptMaterial(infra.ClusterCAKeyPEM, infra.ClusterCACertPEM))
		}

		// Once Key A is reachable through a provider (the replicated store's
		// cakey.SoftwareProvider, or an injected HSM/TPM/KMS one -- either
		// way, n.ClusterCAProv above), ceremony signing moves onto it,
		// overriding whatever CeremonyCA infra.CeremonyCA supplied. That
		// input is the bootstrap-window CeremonyCA
		// (ceremony.NewProviderCA(cakey.StaticProvider), wrapping the
		// in-memory key cmd/qrdbd's awaitUnseal holds before any store
		// exists) built for BuildSealServicesOnly, which has no KV service
		// and so no ClusterCAProv to offer. BuildServices is reached only
		// after the store is live, so from here on ceremony-sign-csr
		// resolves the signer and certificate fresh from ClusterCAProv on
		// every call (ProviderCA's own doc comment) -- reflecting a
		// re-seal/re-unseal or an HSM failover immediately, exactly like
		// every other post-unseal consumer of Key A. This runs BEFORE
		// buildTenantServiceOpts below, which reads the ceremony CA back out
		// via coreSvc.CA() for WithTenantCeremonyCA -- a tenant created from
		// here on must see the SAME override, not the bootstrap-window value
		// that was live when n.Ceremony was first constructed.
		if n.Ceremony != nil && n.ClusterCAProv != nil {
			if coreSvc, ok := service.CeremonyServiceCore(n.Ceremony); ok {
				if providerCA, caErr := ceremony.NewProviderCA(n.ClusterCAProv); caErr == nil {
					// ReplaceCA, not SetCA: the ceremony core service may be
					// the SAME instance reused from the sealed window
					// (Infra.CeremonyCoreSvc), whose SetCA(infra.CeremonyCA)
					// already ran there and set a bootstrap-window CA.
					// SetCA's "never overwrite" rule would make that
					// permanent; ReplaceCA swaps it for ClusterCAProv in
					// every ceremony state, so a joiner and a restarted
					// founder -- which reach here operational, with no CA
					// of their own -- serve every CA operation from the
					// replicated Key A. Holder authorities built earlier
					// share the core's live CA cell and see it too.
					coreSvc.ReplaceCA(providerCA)
				}
			}
		}

		tenantOpts := buildTenantServiceOpts(infra)
		// A tenant onboarded before its barrier existed gets its first admin's
		// account as soon as the barrier is usable.
		n.adminCompletion = n.completePendingTenantAdmin(log)
		tenantOpts = append(tenantOpts, tenant.WithBarrierReadyHook(n.adminCompletion))
		if n.Ceremony != nil {
			if coreSvc, ok := service.CeremonyServiceCore(n.Ceremony); ok {
				tenantOpts = append(tenantOpts, tenant.WithTenantHolderDeps(coreSvc.HolderDeps()))
			}
		}
		// A prefix tenant's IAM lives in the shared store, confined to its own
		// "{tenantID}/" namespace -- exactly tenant.IdentityNamespace, the
		// same confinement StoreResolver.sharedFor applies for every OTHER
		// prefix-tenant IAM read/write, including the ones `roles
		// list`/`reconcile` make moments after this CreateTenant call
		// returns. The routed role service (n.Role, reassigned further below)
		// cannot be used here: it is built from n.Tenant, which is this very
		// construction and does not exist yet. Reusing the unscoped
		// n.Role / role.NewStore(authStore) instance instead -- without this
		// namespace wrapper -- would write the seeded roles to a DIFFERENT
		// key than the routed reads later look under, landing roles the
		// tenant's own `roles list` can never see. See tenant.RoleSeeder's
		// doc comment.
		tenantOpts = append(tenantOpts, tenant.WithRoleSeeder(roleSeederAdapter{shared: authStore}))
		// The in-process host's seeder (ruling 1957) writes through the
		// same shared store, so its reconciles match first-boot seeding.
		n.hostRoleSeeder = &BuiltInRoleSeeder{shared: authStore, audit: infra.AuditLogger}
		// Every node serving an isolated tenant initializes its own key from
		// the owner's signed epoch-1 init statement (startBarrierInitWatcher,
		// startLocalBarrierInitWatcher), so an isolated tenant is admitted, and
		// its statement claimed, only once every member can: both wait on the
		// per-node-barrier-keys activation, which a standalone node does not
		// gate. Onboarding pins each tenant's first admin as the anchor its
		// statements verify against.
		barrierInit := newBarrierInit(n.KV, infraClock(infra))
		perNodeKeys := perNodeBarrierKeysRequired(infra.Host)
		tenantOpts = append(tenantOpts,
			tenant.WithPerNodeBarrierKeysGate(isolatedTenantRequired(infra.Host, perNodeKeys)),
			tenant.WithBarrierInitBook(barrierInit.book(perNodeKeys)))
		// Tenant metadata (TenantInfo) is replicated cluster state: back it with
		// the REPLICATED system shard via the KV service — exactly like the
		// user, role, and placement stores — so a tenant created on one node is
		// visible on every node. The per-tenant barrier lifecycle still runs
		// through infra.BarrierRegistry; only TenantInfo persistence moves onto
		// Raft consensus. (Previously this used infra.SealBarrier, the
		// node-local seal store, which left a created tenant invisible to
		// followers and broke tenant resolution after a leader change/restart.)
		tenantMetaStore := kvSealBackend{
			KVStore:            newKVStoreAdapter(n.KV, n.Index),
			tx:                 n.Transaction,
			clusterTrustDomain: infra.ClusterTrustDomain,
		}
		tenantSvcInst, err := tenant.NewTenantService(
			tenantMetaStore, infra.BarrierRegistry, log, tenantOpts...)
		if err != nil {
			return &TenantServiceError{Err: err}
		}
		n.Tenant = tenantSvcInst
		// The host seeder refuses a tenant with no stored record (#2292).
		n.hostRoleSeeder.tenants = tenantSvcInst
		barrierInit.selfInit = tenantSvcInst
		barrierInit.tenants = tenantSvcInst
		barrierInit.members = infra.Host
		n.BarrierInit = barrierInit
		n.PlacementPolicy = barrierInit.placementPolicies(infra.Host, servingSetPlacementRequired(infra.Host), n.tenantCA)

		// One-time, non-fatal compatibility migration: older builds persisted
		// TenantInfo to the node-local seal store. Copy any such records that are
		// not yet in the replicated store so existing tenants survive the upgrade.
		// On a fresh cluster the source is empty and this is a no-op.
		if migrated, mErr := tenant.MigrateMetadata(ctx, infra.SealBarrier, tenantMetaStore, log); mErr != nil {
			log.Warn("tenant metadata migration failed; continuing",
				slog.String("error", mErr.Error()))
		} else if migrated > 0 {
			log.Info("migrated tenant metadata from local seal store to replicated store",
				slog.Int("count", migrated))
		}
	}

	return nil
}

// ceremonyService returns the node's core ceremony service — infra's when
// one is threaded through from the sealed-window phase or across an
// in-process data-plane restart, a new one otherwise — configured with the
// CA, the factor registry and the PIN backend.
// Configuration is applied to a threaded instance too, so the post-unseal
// graph cannot run with dependencies the sealed window had, and a threaded
// instance is rebound to this graph's barrier: a restart builds a new barrier
// instance, and the ceremony service carries the holders and the unclaimed
// envelopes across to it.
func ceremonyService(infra Infra, log *slog.Logger) (*ceremony.CeremonyService, error) {
	svc := infra.CeremonyCoreSvc
	if svc != nil {
		svc.Rebind(infra.SealBarrier)
	}
	if svc == nil {
		dataDir := infra.CeremonyDataDir
		if dataDir == "" {
			dataDir = filepath.Join(infra.DataDir, "seal")
		}
		created, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{
			DataDir:         dataDir,
			ServerCertPEM:   infra.ServerCertPEM,
			ClientCACertPEM: infra.ClientCACertPEM,
		}, infra.SealBarrier, log)
		if err != nil {
			return nil, &CeremonyServiceError{Err: err}
		}
		svc = created
	}
	svc.SetCA(infra.CeremonyCA)
	// Every certificate the ceremony issues names its tenant SPIFFE ID under
	// this domain, agreeing with its OU (auth.TenantFromClientCert).
	svc.SetTrustDomain(infra.ClusterTrustDomain)
	svc.SetFactorRegistry(infra.FactorRegistry)
	// The SO PIN lockout is installed where the composer chose the backend
	// (NewSealStorePINBackend, server.WithPINBackend); NewLockoutBackend is
	// idempotent, so a backend that arrives decorated keeps its one counter,
	// and one that does not is never left without a lockout.
	svc.SetPINBackend(pin.NewLockoutBackend(infra.PINBackend))
	svc.SetQuorumLimiter(QuorumLimitWith(infra.HolderActLimiter))
	svc.SetClock(infra.Clock)
	svc.SetAuditLogger(infra.AuditLogger)
	svc.SetAuditFailurePolicy(infra.AuditFailurePolicy)
	svc.SetSeparationOfDuties(infra.SeparationOfDuties)
	return svc, nil
}

// buildEnrollmentServices constructs tenant onboarding and certificate
// enrolment over the node's FINAL user and role services. It runs after
// BuildServices has replaced n.User and n.Role with their tenant-routed
// versions: built any earlier, the two services would hold the raw shared
// store's IAM services and never see an account of a tenant whose identity
// records are routed elsewhere -- or, for a prefix tenant, see them under
// the wrong namespace -- so a CSR for an account created through the API
// would be refused as "no such account". A node without a certificate
// provider gets neither service.
func (n *Node) buildEnrollmentServices(infra Infra, log *slog.Logger) {
	if n.CertProv == nil {
		return
	}
	certStore := newKVStoreAdapter(n.KV, n.Index)

	// Tenant onboarding and certificate enrolment. Trust anchors and
	// pending tenant admins live in the same replicated store as Key B,
	// each confined to its tenant's identity namespace, unless the
	// embedder injected its own trust store (infra.TrustAnchors). Every
	// change to the anchors is announced on ClientTrustChanges so a
	// composer's client-auth trust pool drops its cached widening at once.
	anchors := infra.TrustAnchors
	if anchors == nil {
		anchors = trustanchor.NewKVRegistry(certStore,
			trustanchor.WithAnchorAuditLogger(infra.AuditLogger),
			trustanchor.WithAnchorAuditPolicy(infra.AuditFailurePolicy))
	}
	// Anchors an Add commits on this node join its client-trust pool before
	// Add returns, so a tenant create's bring-your-own-CA admin authenticates
	// here the moment the create answers (#2240), not after a rebuild.
	n.TrustAnchors = admitAddedAnchors(trustanchor.Observe(anchors, n.ClientTrustChanges.Notify), n.admitClientTrustAnchors)
	// A strict tenant's pending first admin and SO wait on platform storage
	// as username and key fingerprint only, until its barrier is set up.
	n.PendingAdmins, n.PendingSOs = n.newPendingAccountStores(certStore)
	n.CertTargets = service.NewCertTargetGuard()
	enrollmentOpts := []service.CertEnrollmentOption{
		service.WithEnrollmentTrustDomain(infra.ClusterTrustDomain),
		service.WithEnrollmentAuditLogger(infra.AuditLogger),
		service.WithEnrollmentAuditPolicy(infra.AuditFailurePolicy),
		service.WithEnrollmentClientTrust(service.ClientTrustRefresherFunc(n.settleClientTrust)),
	}
	// The tenants' standing delegation policies sit beside their
	// certificates, in the CA that mints under them (#1186).
	if policies, ok := n.CertProv.(cert.DelegationPolicyStore); ok {
		enrollmentOpts = append(enrollmentOpts, service.WithDelegationPolicyStore(policies), service.WithEnrollmentTenants(n.Tenant))
	}
	n.CertEnrollment = service.NewCertEnrollmentService(n.CertProv, n.User, n.TrustAnchors, enrollmentOpts...)
	onboardingDeps := service.TenantOnboardingDeps{
		Tenants:     n.Tenant,
		Users:       n.User,
		Roles:       n.Role,
		Certs:       n.CertProv,
		Anchors:     n.TrustAnchors,
		Pending:     n.PendingAdmins,
		PendingSOs:  n.PendingSOs,
		TrustDomain: infra.ClusterTrustDomain,
		Logger:      log,
		AuditPolicy: infra.AuditFailurePolicy,
		ClientTrust: service.ClientTrustRefresherFunc(n.RefreshClientTrust),

		SeparationOfDuties: infra.SeparationOfDuties,
	}
	n.onboardingAudit = n.buildOnboardingAudit(infra, certStore)
	onboardingDeps.PendingAudit = n.onboardingAudit.PendingAudit
	onboardingDeps.Audit = n.onboardingAudit.Audit
	onboardingDeps.TenantTrail = n.onboardingAudit.TenantTrail
	onboardingDeps.LocalTrail = n.onboardingAudit.LocalTrail
	// The anchor every node verifies a tenant barrier's epoch-1 init statement
	// against is the first admin onboarding records.
	if n.BarrierInit != nil {
		onboardingDeps.BarrierAnchors = onboardingPins{Pins: n.BarrierInit.Anchors, kv: n.BarrierInit.KV}
	}
	if n.PlacementPolicy != nil {
		onboardingDeps.PlacementPolicies = n.PlacementPolicy
	}
	// The resolver routes isolated tenants to their home stores, so it is
	// also what provisions one; its source is attached once the data plane
	// that hosts the homes is built (AttachTenantHomes in raft mode,
	// AttachLocalTenantHomes on a standalone node).
	if homes, ok := n.StoreResolver.(tenant.HomeRouter); ok {
		onboardingDeps.Homes = homes
	}
	// A tenant whose identity records are behind its own barrier keeps its
	// Key B CA there too, sealed until its first admin initializes it, so that
	// admin's CSR is signed by the cluster CA (Key A), as system first boot
	// signs its own admin's. A node with no cluster CA key (BYO-TLS) leaves
	// the seam nil: the onboarding service signs a system-managed barrier's
	// admin with its Key B, which serves from create, and refuses a
	// self-managed one's CSR as system first boot refuses one, so that admin
	// brings their own certificate.
	if n.ClusterCAProv != nil {
		signer, err := clusterCAAdminSigner(n.ClusterCAProv, infra.ClusterTrustDomain)
		if err != nil {
			log.Warn("lifecycle: tenant first-admin CSRs for self-managed isolated tenants will be refused",
				slog.String("error", err.Error()))
		} else {
			onboardingDeps.PendingAdminSigner = signer
		}
	}
	n.onboarding = service.NewTenantOnboardingService(onboardingDeps)
	n.TenantOnboarding = n.onboarding

	// Invitation self-enrolment. invitationUsers is n.User (the FINAL,
	// tenant-routed service this function runs after) asserted to
	// user.CertActivator too; the routing service implements both, so this
	// never fails in production -- it guards only a Users seam a future
	// composer might narrow.
	if invitationUsers, ok := n.User.(service.InvitationUsers); ok && n.StoreResolver != nil {
		invites, err := invite.NewTenantStore(n.StoreResolver)
		// A TTL Config.Validate already rejected is refused here too, rather
		// than guessed at with a fallback: an invitation's lifetime is a
		// security-relevant bound, not a value to silently substitute for.
		ttl, terr := qrdbconfig.ParseInvitationTTL(infra.InvitationTTL)
		perSource, perTenant, lerr := infra.InvitationRedeemLimit.Resolved()
		if err != nil || terr != nil || lerr != nil {
			log.Warn("lifecycle: invitation self-enrolment is disabled",
				"store_error", err, "ttl_error", terr, "redeem_limit_error", lerr)
		} else {
			// Redemption is the one verb any caller may make with no
			// credential, so it is always throttled: a composer's limiter
			// when injected (its owner closes it), else a per-node token
			// bucket this node closes on stop.
			limiter := infra.InvitationRedeemLimiter
			if limiter == nil {
				bucket := ratelimit.NewTokenBucketLimiter(ratelimit.WithClock(infra.Clock))
				n.addCloser(bucket.Close)
				limiter = bucket
			}
			invitations := service.NewInvitationService(service.InvitationDeps{
				RedeemLimiter:   limiter,
				RedeemPerSource: ratelimit.Policy{RatePerSecond: perSource.RatePerSecond, Burst: perSource.Burst},
				RedeemPerTenant: ratelimit.Policy{RatePerSecond: perTenant.RatePerSecond, Burst: perTenant.Burst},
				Now:             infraClock(infra).Now,
				Invitations:     invites,
				Users:           invitationUsers,
				Certs:           n.CertProv,
				Anchors:         n.TrustAnchors,
				Tenants:         n.Tenant,
				TTL:             ttl,
				TrustDomain:     infra.ClusterTrustDomain,
				AuditLogger:     infra.AuditLogger,
				AuditPolicy:     infra.AuditFailurePolicy,
				RequireKeyPin:   infra.InvitationRequireKeyPin,
			})
			n.Invitations = invitations
			// Config.Validate already refused any other value; a mode that
			// still fails to parse is invite_only, the closed default.
			mode, _ := qrdbconfig.ParseRegistrationMode(infra.RegistrationMode)
			n.Registration = service.NewRegistrationService(service.RegistrationDeps{
				Invitations: invitations,
				NodeDefault: tenant.RegistrationMode(mode),
				Gate:        infra.RegistrationGate,
			})
		}
	}
}

// onboardingAuditWiring is where the tenant onboarding service files its
// audit records (service.TenantOnboardingDeps).
type onboardingAuditWiring struct {
	PendingAudit tenantadmin.AuditStore
	Audit        audit.AuditLogger
	TenantTrail  audit.AuditLogger
	LocalTrail   audit.AuditLogger
}

// buildOnboardingAudit builds the onboarding service's audit wiring.
func (n *Node) buildOnboardingAudit(infra Infra, certStore kvstore.KVStore) onboardingAuditWiring {
	route := onboardingAuditRoute{node: n}
	w := onboardingAuditWiring{
		// A strict tenant's pending record names its first admin: it is kept
		// in the tenant's own home store, never platform storage.
		PendingAudit: &onboardingPendingStore{
			route:    route,
			platform: tenantadmin.NewAuditKVStore(certStore),
		},
	}
	if infra.AuditLogger != nil {
		// A strict tenant's event never reaches the platform sink (the
		// node-local trail aggregated with the opt-in replicated trail); it
		// goes to the tenant's own trail only.
		w.Audit = &onboardingTrail{route: route, strict: n.TenantTrail, other: infra.AuditLogger}
	}
	if infra.AuditLogger != nil && n.ReplicatedAudit != nil {
		// A strict tenant's event is written to its own trail whether or not
		// replicated audit is enabled for it (the opt-in gate would drop
		// it), and never to the node-local trail.
		w.TenantTrail = &onboardingTrail{route: route, strict: n.TenantTrail, other: n.ReplicatedAudit}
		w.LocalTrail = &onboardingTrail{route: route, strict: nil, other: n.nodeLocalAudit}
	}
	return w
}

// onboardingAuditRoute decides which tenants' onboarding audit stays inside
// the tenant: a strict tenant (its own policy or the cluster floor), by the
// same decision the audit resolver routes by. A tenant whose policy cannot
// be read is treated as strict, so an unreadable policy never sends an
// identifying record to platform storage.
type onboardingAuditRoute struct {
	node *Node
}

func (r onboardingAuditRoute) strict(ctx context.Context, tenantID string) bool {
	if tenantid.IsSystem(tenantID) {
		return false
	}
	lookup := &nodeAuditIsolationLookup{node: r.node}
	info, err := lookup.GetTenant(ctx, tenantID)
	if err != nil || info == nil {
		return true
	}
	floor, err := lookup.ClusterIsolationPolicy(ctx)
	if err != nil {
		return true
	}
	return tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) == tenant.ClusterIsolationPolicyStrict
}

// StrictTenantOnboardingAuditError is returned when a strict tenant's pending
// onboarding audit record cannot be kept in the tenant's home store (no home,
// or the home is sealed). The record is refused rather than written to
// platform storage.
type StrictTenantOnboardingAuditError struct {
	TenantID string
	Err      error
}

func (e *StrictTenantOnboardingAuditError) Error() string {
	return "lifecycle: strict tenant " + strconv.Quote(e.TenantID) +
		"'s onboarding audit record has no home store: " + e.Err.Error()
}

func (e *StrictTenantOnboardingAuditError) Unwrap() error { return e.Err }

// ErrorClass reports the refusal as a failed precondition on every
// transport: the tenant's home store is missing or sealed, which no retry of
// the same call restores, and the refusal wins over the sealed-store cause it
// wraps. (pkg/api/errclass cannot name this type: this package imports it.)
func (e *StrictTenantOnboardingAuditError) ErrorClass() errclass.Class {
	return errclass.FailedPrecondition
}

// errNoTenantHome is the cause when a strict tenant does not resolve to a
// home store.
var errNoTenantHome = errors.New("the tenant does not resolve to a home store")

// onboardingPendingStore keeps a strict tenant's pending onboarding record in
// the tenant's home store and every other tenant's on platform storage.
type onboardingPendingStore struct {
	route    onboardingAuditRoute
	platform tenantadmin.AuditStore
}

var _ tenantadmin.AuditStore = (*onboardingPendingStore)(nil)

func (s *onboardingPendingStore) store(ctx context.Context, tenantID string) (tenantadmin.AuditStore, error) {
	home, strict, err := s.route.strictHome(ctx, tenantID)
	if !strict {
		return s.platform, nil
	}
	if err != nil {
		return nil, &StrictTenantOnboardingAuditError{TenantID: tenantID, Err: err}
	}
	return tenantadmin.NewAuditKVStore(home), nil
}

// strictHome resolves a strict tenant's home store. strict is false for
// every other tenant, whose records stay on platform storage. A strict
// tenant whose home does not resolve, or is not readable (a sealed
// self-managed barrier), returns the cause and no store: the caller fails
// closed and never falls back to platform storage.
func (r onboardingAuditRoute) strictHome(ctx context.Context, tenantID string) (home kvstore.KVStore, strict bool, err error) {
	if !r.strict(ctx, tenantID) {
		return nil, false, nil
	}
	resolver := r.node.StoreResolver
	locator, ok := resolver.(tenant.HomeLocator)
	if !ok {
		return nil, true, errNoTenantHome
	}
	inHome, err := locator.InHome(ctx, tenantID)
	if err != nil {
		return nil, true, err
	}
	if !inHome {
		return nil, true, errNoTenantHome
	}
	home, err = resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, true, err
	}
	return home, true, nil
}

// pendingAccountStore keeps every tenant's pending first admin (or security
// officer) on platform storage. A strict tenant's record holds its username
// and public-key (SPKI) fingerprint only, nothing secret (ruling 1888, QR-1a
// (c)): the certificate's expiry and serial are not kept, and no credential,
// PIN or hash is. That record is what the barrier's first-init window checks
// the initializing certificate against; it is never written to the tenant's
// home store. The completion that runs once the barrier is set up binds the
// account in the home and deletes the record (Delete), so no platform record
// of a strict tenant's account outlives its barrier setup.
type pendingAccountStore struct {
	route    onboardingAuditRoute
	platform tenantadmin.Store
}

var _ tenantadmin.Store = (*pendingAccountStore)(nil)

// newPendingAccountStores returns the node's pending-admin and pending-SO
// stores over certStore, the platform's identity store.
func (n *Node) newPendingAccountStores(certStore kvstore.KVStore) (admins, sos tenantadmin.Store) {
	route := onboardingAuditRoute{node: n}
	admins = &pendingAccountStore{route: route, platform: tenantadmin.NewKVStore(certStore)}
	sos = &pendingAccountStore{route: route, platform: tenantadmin.NewSOKVStore(certStore)}
	return admins, sos
}

// strictRecord is the part of p a strict tenant's platform record keeps: the
// username and the SPKI fingerprint, nothing else.
func strictRecord(p *tenantadmin.Pending) *tenantadmin.Pending {
	if p == nil {
		return nil
	}
	return &tenantadmin.Pending{Username: p.Username, Thumbprint: p.Thumbprint}
}

func (s *pendingAccountStore) Create(ctx context.Context, tenantID string, p *tenantadmin.Pending) error {
	if s.route.strict(ctx, tenantID) {
		p = strictRecord(p)
	}
	return s.platform.Create(ctx, tenantID, p)
}

func (s *pendingAccountStore) Get(ctx context.Context, tenantID string) (*tenantadmin.Pending, error) {
	return s.platform.Get(ctx, tenantID)
}

func (s *pendingAccountStore) Delete(ctx context.Context, tenantID string, read *tenantadmin.Pending) (bool, error) {
	return s.platform.Delete(ctx, tenantID, read)
}

func (s *onboardingPendingStore) Create(ctx context.Context, tenantID string, record []byte) error {
	st, err := s.store(ctx, tenantID)
	if err != nil {
		return err
	}
	return st.Create(ctx, tenantID, record)
}

func (s *onboardingPendingStore) Get(ctx context.Context, tenantID string) ([]byte, error) {
	st, err := s.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return st.Get(ctx, tenantID)
}

func (s *onboardingPendingStore) Delete(ctx context.Context, tenantID string, read []byte) (bool, error) {
	st, err := s.store(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return st.Delete(ctx, tenantID, read)
}

func (s *onboardingPendingStore) Replace(ctx context.Context, tenantID string, read, next []byte) (bool, error) {
	st, err := s.store(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return st.Replace(ctx, tenantID, read, next)
}

// onboardingTrail routes an onboarding audit event by its tenant: a strict
// tenant's to strict, every other tenant's to other. A nil sink records
// nothing for its tenants and reports no trail on Query.
type onboardingTrail struct {
	route  onboardingAuditRoute
	strict audit.AuditLogger
	other  audit.AuditLogger
}

var _ audit.AuditLogger = (*onboardingTrail)(nil)

func (t *onboardingTrail) sink(ctx context.Context, tenantID string) audit.AuditLogger {
	if t.route.strict(ctx, tenantID) {
		return t.strict
	}
	return t.other
}

func (t *onboardingTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	sink := t.sink(ctx, ev.TenantID)
	if sink == nil {
		return nil
	}
	return sink.Emit(ctx, ev)
}

func (t *onboardingTrail) Query(ctx context.Context, f audit.Filter) (*audit.Page, error) {
	sink := t.sink(ctx, f.TenantID)
	if sink == nil {
		return &audit.Page{Total: -1}, nil
	}
	return sink.Query(ctx, f)
}

// Close closes nothing: the sinks are the node's and close with it.
func (t *onboardingTrail) Close() error { return nil }

// AppendOnceEnabled forwards the onboarding service's append-once question to
// the sink the tenant's events go to; a sink that does not answer it is
// treated as append-once.
func (t *onboardingTrail) AppendOnceEnabled(ctx context.Context, tenantID string) (bool, error) {
	reporter, ok := t.sink(ctx, tenantID).(interface {
		AppendOnceEnabled(ctx context.Context, tenantID string) (bool, error)
	})
	if !ok {
		return true, nil
	}
	return reporter.AppendOnceEnabled(ctx, tenantID)
}

// BuildSealServicesOnly constructs the subset of seal-gated services that
// do NOT require a Raft host: Barrier, Credential, Ceremony, and (when a
// BarrierRegistry is supplied) Tenant. It is intended for the pre-host
// "sealed-window" boot phase where the data-plane Pebble instance cannot
// yet be opened because the storage barrier is sealed.
//
// The returned Node has nil core data-plane services (KV, MVCC, Watch,
// etc.) and nil CertProvider. The caller is expected to bring the host
// up after the operator drives the unseal API and to then call
// BuildServices for the full service graph; the seal service instances
// returned here can be threaded into BuildServices' Infra (via
// SealBarrier, BarrierRegistry, CredentialCoreSvc) so the post-unseal
// graph reuses them rather than re-instantiating.
//
// infra.SealBarrier and infra.CredentialCoreSvc are required. infra.Host
// and infra.WatchHub are NOT consulted and may be nil. infra.DataDir is
// used only as the default for the ceremony data dir when
// infra.CeremonyDataDir is empty.
func BuildSealServicesOnly(ctx context.Context, infra Infra) (*Node, error) {
	_ = ctx // reserved for future use by barrier operations
	if infra.SealBarrier == nil {
		return nil, &NilSealBarrierError{}
	}
	if infra.CredentialCoreSvc == nil {
		return nil, &NilCredentialCoreError{}
	}

	log := infra.Logger
	if log == nil {
		log = slog.Default()
	}

	n := &Node{}
	n.Credential = service.NewCredentialService(infra.CredentialCoreSvc, credentialServiceOptions(infra)...)
	n.credentialCore = infra.CredentialCoreSvc

	ceremonyCoreSvc, err := ceremonyService(infra, log)
	if err != nil {
		return nil, err
	}
	n.Ceremony = service.NewCeremonyService(ceremonyCoreSvc)
	n.Barrier = service.NewBarrierServiceWithCeremony(infra.SealBarrier, ceremonyCoreSvc)

	if infra.BarrierRegistry != nil {
		tenantOpts := buildTenantServiceOpts(infra)
		tenantOpts = append(tenantOpts, tenant.WithTenantHolderDeps(ceremonyCoreSvc.HolderDeps()))
		// The sealed-window service graph has no Raft host (the data plane
		// cannot be opened while the storage barrier is sealed), so this tenant
		// service is necessarily backed by the node-local seal store rather than
		// the replicated system shard. That is acceptable because the
		// sealed-window listener exposes ONLY the barrier, ceremony, and
		// credential services — tenant CRUD is never invoked during the sealed
		// window. The replicated, cluster-visible tenant service is built
		// post-host in BuildServices (buildSealServices); per-tenant barrier
		// restore at boot (BarrierRegistry.RestoreVolumeTenants) reads the
		// volume catalog's Assignments and the registry's own
		// __registry:tenant_posture/ records, not TenantInfo, so this
		// seal-backed instance is never consulted for tenant resolution.
		tenantSvcInst, err := tenant.NewTenantService(
			infra.SealBarrier, infra.BarrierRegistry, log, tenantOpts...)
		if err != nil {
			return nil, &TenantServiceError{Err: err}
		}
		n.Tenant = tenantSvcInst
	}

	return n, nil
}

// resolveReplicaID maps a configured Raft ReplicaID onto the Snowflake node
// field. A zero ReplicaID (standalone default not yet materialised) maps to
// node 1, matching the qrdb standalone convention. Values above the 10-bit
// Snowflake node range are rejected by dao.NewSnowflakeGenerator.
func resolveReplicaID(id uint64) uint64 {
	if id == 0 {
		return 1
	}
	return id
}

// nodeUserIDGenerator is the generator BuildServices' user stores share: the
// process's one generator for the node's replica id (useridgen.For), the one
// every other user store in the process (cmd/qrdbd's bootstrap stores) takes
// too, so they all draw from one sequence. Two Snowflake generators seeded
// with the same replica id each start at zero and repeat each other's ids
// within a millisecond (go-qrdb#2608).
func nodeUserIDGenerator(infra Infra) (dao.IDGenerator, error) {
	return useridgen.For(resolveReplicaID(infra.ReplicaID))
}

// moveJournalReplicaRefusal is the placement store's replica-add fence
// refusal: the stored move journal names the tenant's move, answered as the
// same *volume.TenantMovingReplicaError the early MoveFence reads give. A
// journal that does not decode still refuses (the fence fails closed), with
// the tenant's id only.
func moveJournalReplicaRefusal(tenantID string, journal []byte) error {
	refusal := &volume.TenantMovingReplicaError{TenantID: tenantID}
	var m volume.Move
	if err := json.Unmarshal(journal, &m); err == nil {
		refusal.FromPool, refusal.ToPool, refusal.State = m.FromPool, m.ToPool, m.State
	}
	return refusal
}

// buildTenantServiceOpts returns the TenantServiceOptions derived from the
// Infra. The TenantService resolves barrier strategies through
// Infra.BarrierKeyProvider, else the default provider over
// Infra.StrategyRegistry, and names this node by nodeIdentity in every
// barrier-key request.
func buildTenantServiceOpts(infra Infra) []tenant.TenantServiceOption {
	// An undone create's acknowledgements are written under nodeIdentity and
	// counted against a roster of the same identities.
	opts := []tenant.TenantServiceOption{
		tenant.WithNodeID(nodeIdentity(infra.Host)),
		tenant.WithTenantUndoGate(tenantUndoRequired(infra.Host)),
		tenant.WithIsolationFloorGate(isolationFloorRequired(infra.Host)),
		tenant.WithUndoCleanupRoster(undoCleanupRoster(infra.Host)),
		tenant.WithStrictIsolationGate(strictIsolationRequired(infra.Host)),
	}
	if !infra.AuthEnabled {
		opts = append(opts, tenant.WithAuthenticationDisabled())
	}
	// Reserve the node's own data directory so an operator-supplied dedicated
	// DataRoot (WithDataRoot) can never be placed equal to, above, or below the
	// system data dir — which would nest a tenant's dedicated disk inside the
	// daemon's own storage and cause data-confusion. Pool-base and existing-
	// tenant overlap are checked unconditionally in CreateTenant; this activates
	// the system-data-dir arm of that check in production.
	if infra.DataDir != "" {
		opts = append(opts, tenant.WithReservedDataRoots(infra.DataDir))
	}
	switch {
	case infra.BarrierKeyProvider != nil:
		opts = append(opts, tenant.WithBarrierKeyProvider(infra.BarrierKeyProvider))
	case infra.StrategyRegistry != nil:
		opts = append(opts, tenant.WithBarrierKeyProvider(seal.NewBarrierKeyProvider(infra.StrategyRegistry)))
	}
	if infra.DefaultTenantQuotas != nil {
		opts = append(opts, tenant.WithDefaultQuotas(infra.DefaultTenantQuotas))
	}
	if infra.DefaultTenantEntitlements != nil {
		opts = append(opts, tenant.WithDefaultEntitlements(infra.DefaultTenantEntitlements))
	}
	if infra.SignedInitTTL > 0 {
		opts = append(opts, tenant.WithSignedInitTTL(infra.SignedInitTTL))
	}
	if infra.ClusterSealer != nil {
		opts = append(opts, tenant.WithClusterSealer(infra.ClusterSealer))
	}
	// The TenantService's own volume-pool reservation
	// (reserveAndRegisterVolumeTenant) needs the SAME allocator
	// BarrierRegistry resolves tenant placement through -- see
	// BarrierRegistry.VolumeAllocator's doc comment. Composers (cmd/qrdbd,
	// sdk/go/node) attach the allocator onto BarrierReg themselves; this is
	// the single place that forwards it into the TenantService they share.
	if infra.BarrierRegistry != nil {
		if allocator := infra.BarrierRegistry.VolumeAllocator(); allocator != nil {
			opts = append(opts, tenant.WithVolumeAllocator(allocator))
		}
	}
	return opts
}

// databaseUnsealGate is the node unseal's veto for a database barrier: the
// cluster seal record of the database, named by its tenant and name as the
// barrier is keyed, refuses it.
func databaseUnsealGate(sealer clusterseal.Sealer) func(name, tenantID string) bool {
	return func(name, tenantID string) bool {
		return sealer.Refuses(clusterseal.DatabaseBarrier(tenantid.Normalize(tenantID), name))
	}
}

// barrierServiceOpts returns the BarrierService options infra asks for.
func (n *Node) barrierServiceOpts(infra Infra) []service.BarrierServiceOption {
	var opts []service.BarrierServiceOption
	if infra.ClusterSealer != nil {
		opts = append(opts, service.WithClusterSealer(infra.ClusterSealer))
	}
	// A seal of the node barrier seals the whole node: every tenant barrier
	// with it.
	if infra.BarrierRegistry != nil {
		opts = append(opts, service.WithBarrierRegistry(infra.BarrierRegistry))
	}
	if infra.DatabaseManager != nil {
		opts = append(opts, service.WithBarrierDatabases(infra.DatabaseManager))
	}
	// It pauses every Raft shard the node hosts before any key goes.
	if infra.ShardPauser != nil {
		opts = append(opts, service.WithShardPauser(infra.ShardPauser))
	}
	// Its status reports a cluster-wide encryption migration from the
	// replicated record, so every node answers the same.
	if n.ClusterMigStore != nil {
		opts = append(opts, service.WithClusterMigrations(n.ClusterMigStore))
	}
	return opts
}

// newKVStoreAdapter returns a kvstore.AtomicKVStore backed by the given
// KVServicer. Writes are proposed through the service; reads are
// linearizable. Every engine implements PutIfAbsent/CompareAndSwap/
// CompareAndDelete natively (kvStoreAdapter's own doc comment), so the
// widened return type costs nothing and lets a caller needing only the
// single-key atomic capability use this adapter directly rather than
// re-asserting for a capability it already has. A caller that needs
// MULTI-key atomic batches instead -- cakey.NewSoftwareProvider's split
// key/certificate records, in particular -- needs
// kvstore.MultiGuardedBatchKVStore, which this adapter does NOT provide;
// see NewGuardedKVStoreAdapter below.
//
// idx is the IndexServicer for the SAME shard, which is what makes the
// returned store's secondary indexes real. Pass nil only where no index
// subsystem exists; the store then refuses index operations with
// kvstore.ErrIndexUnsupported rather than answering them empty.
func newKVStoreAdapter(svc service.KVServicer, idx service.IndexServicer) kvstore.AtomicKVStore {
	return &kvStoreAdapter{svc: svc, idx: idx}
}

// newMinimalLogger wraps a *slog.Logger as a *logger.Logger for packages
// that require the project's structured logger type. A warn-level JSON
// logger is created from the slog.Logger's handler level.
func newMinimalLogger(log *slog.Logger) *logger.Logger {
	_ = log // slog.Logger attrs not currently extractable into LogConfig
	l, err := logger.New(logger.LogConfig{
		Level:  "warn",
		Format: "json",
		Output: "stderr",
	})
	if err != nil {
		panic("lifecycle: failed to create minimal logger: " + err.Error())
	}
	return l
}

// buildUserAuthFactorService migrates any legacy untenanted auth-factor
// records into their owning tenants and assigns the tenant-routed M14 service
// to n.UserAuthFactor.
//
// It is called from BOTH IAM-routing branches — seal-enabled and seal-disabled
// — for the same reason routing itself is: keyspace isolation is not a
// property of encryption, and a node with the seal subsystem off still has
// tenants whose credentials must not resolve each other's logins
// (go-qrdb#393).
//
// legacy is the UNCONFINED shared store, which is exactly what the resolver
// wraps; the migration reads the flat "__sys:auth/..." keys out of it and
// writes each record into "{tenant}/__sys:auth/...". It runs inside the
// service, before the service answers anything — NOT here. This function is
// called while the shard is still electing, and a linearizable read at that
// moment fails with "not leader, leader unknown" on a node that is otherwise
// healthy, which would turn a migration into a failed boot.
func (n *Node) buildUserAuthFactorService(_ context.Context, resolver tenant.StoreResolver, legacy kvstore.KVStore, trail audit.AuditLogger, log *slog.Logger) error {
	svc, err := service.NewRoutingUserAuthFactorService(service.RoutingUserAuthFactorServiceConfig{
		Resolver:    resolver,
		LegacyStore: legacy,
		AuditLogger: trail,
		Logger:      log,
	})
	if err != nil {
		return &UserAuthFactorServiceError{Err: err}
	}
	n.UserAuthFactor = svc
	return nil
}

// UserStoreOptions maps the operator's auth.mtls_binding_policy onto the user
// store options that enforce it at the data layer, with logger as the store's
// logger. Under "required" the store refuses every change that would leave the
// bootstrap admin unable to log in by certificate -- deleting, renaming,
// disabling or suspending it, dropping mtls from its methods, or withdrawing
// its last live binding (user.WithBootstrapAdminBindingRequired) -- and warns
// through logger as the admin's last key nears expiry. An unrecognised value is
// an *auth.InvalidMTLSBindingPolicyError. BuildServices applies it; a composer
// that builds its own user stores -- the daemon does -- applies the same
// options through this one function.
func UserStoreOptions(mtlsBindingPolicy string, logger *slog.Logger) ([]user.Option, error) {
	policy, err := auth.ParseMTLSBindingPolicy(mtlsBindingPolicy)
	if err != nil {
		return nil, err
	}
	opts := []user.Option{user.WithLogger(logger)}
	if policy == auth.MTLSBindingRequired {
		opts = append(opts, user.WithBootstrapAdminBindingRequired())
	}
	return opts, nil
}

// StateMachineKeepsRevisionHistory reports whether the registered state
// machine type smType keeps MVCC revision history: its descriptor declares
// statemachine.CapabilityMVCC. An unregistered type is reported as keeping
// none.
func StateMachineKeepsRevisionHistory(smType string) bool {
	return keepsRevisionHistory(statemachine.Describe, smType)
}

// SharedNames returns an Infra.SharedDatabaseNames source: the configured
// SQL default database and, when registryList is non-nil, the names it
// returns each time it is called (the shared database registry's
// databases). Empty names and SystemDatabase are dropped and the result is
// deduplicated. registryList may return nil while the registry does not
// exist yet (go-qrdb#1565).
func SharedNames(sqlDefault string, registryList func() []string) func() []string {
	return func() []string {
		seen := map[string]bool{"": true, SystemDatabase: true}
		var out []string
		add := func(name string) {
			if seen[name] {
				return
			}
			seen[name] = true
			out = append(out, name)
		}
		add(sqlDefault)
		if registryList != nil {
			for _, name := range registryList() {
				add(name)
			}
		}
		return out
	}
}

// keepsRevisionHistory applies StateMachineKeepsRevisionHistory's rule to
// the descriptor describe returns for smType, so a test can supply a
// test-local registry instead of registering into the process-global one.
func keepsRevisionHistory(describe func(string) (statemachine.Descriptor, error), smType string) bool {
	d, err := describe(smType)
	if err != nil {
		return false
	}
	return slices.Contains(d.Capabilities, statemachine.CapabilityMVCC)
}
