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

package tenant

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// metadataPrefix is the key prefix for all tenant metadata in the KV store.
// The "__sys:" prefix ensures these keys are excluded from user-facing KV list
// and scan operations by the store's internal-key filter (pkg/store/constants.go).
// Legacy deployments with keys stored under the old "tenants/" prefix would
// need a one-time migration; no in-place migration is performed here.
const metadataPrefix = "__sys:tenants/"

// MetadataKey is the shared-store key of tenant id's metadata record: the
// key GetTenant reads and tenant deletion (or an undone create) removes.
func MetadataKey(id string) string {
	return metadataPrefix + id
}

// IsolationType controls the data isolation strategy for a tenant.
// Both modes provide separate keyspaces; the difference is whether
// an additional cryptographic barrier is layered on top.
type IsolationType string

const (
	// IsolationBarrier routes a tenant's IAM data through a per-tenant
	// cryptographic barrier: its own DEK and a "{tenantID}/" storage
	// namespace in an independent backend. Barrier isolation is strictly
	// opt-in; the system tenant may not use it (it must stay reachable
	// during bootstrap while tenant barriers are sealed).
	IsolationBarrier IsolationType = "barrier"

	// IsolationPrefix isolates tenant data using only logical key
	// prefixing against the shared system store. No per-tenant barrier is
	// applied. This is the default when no isolation type is specified.
	IsolationPrefix IsolationType = "prefix"

	// IsolationVolume gives a tenant a dedicated filesystem DataRoot
	// (allocated from the configured volume pool) hosting a per-tenant local
	// Raft cluster with FULL engines (KV/MVCC/lease/watch/timeseries). The
	// tenant's data lives entirely under its DataRoot and is encrypted at
	// rest under the tenant's own DEK via a per-tenant barrier (registered
	// like IsolationBarrier). Requires the volume pool and the seal
	// subsystem to be configured. This is the Phase-2 dedicated-volume mode.
	IsolationVolume IsolationType = "volume"

	// IsolationRaft gives a tenant a dedicated Raft GROUP per database. Like
	// IsolationVolume the tenant gets a dedicated filesystem DataRoot (from the
	// volume pool) and a per-tenant barrier, but each database runs as its own
	// Raft shard on the SHARED system Host: the shard's state-machine data is
	// rooted under {DataRoot}/databases/{db} (encrypted under the tenant DEK)
	// while the Raft log stays in the shared host LogDB. Requires the volume
	// pool and the seal subsystem. This is the Phase-4 dedicated-raft mode.
	// MVP: each group is a single local replica; multi-node auto-placement is a
	// Phase-4c follow-on.
	IsolationRaft IsolationType = "raft"
)

// TenantInfo holds tenant metadata persisted in the storage backend.
type TenantInfo struct {
	ID            string              `json:"id"`
	Name          string              `json:"name"`
	IsolationType IsolationType       `json:"isolation_type,omitempty"`
	Quotas        *quota.Quotas       `json:"quotas,omitempty"`
	Entitlements  *quota.Entitlements `json:"entitlements,omitempty"`
	// VolumePool is the named volume pool (pkg/volume's catalog) an
	// IsolationVolume or IsolationRaft tenant is placed on. Every node
	// resolves it to its own local mount plus this tenant's id, the
	// parent of the tenant's "barrier" (IAM Pebble) and "databases"
	// (per-tenant Raft host state) subdirectories. For an IsolationBarrier
	// tenant it is the pool the registry placed the barrier's own Pebble on.
	// Empty for prefix tenants.
	VolumePool string `json:"volume_pool,omitempty"`
	// BarrierAutoUnseal selects the dedicated-isolation tenant's barrier
	// key-management mode. False (the secure default) means self-managed: the
	// tenant admin initializes and unseals their own barrier, which comes up
	// sealed after a restart. True means system-managed auto-unseal: the tenant
	// root key is wrapped under the system barrier so the barrier is
	// auto-initialized at create and re-attached credential-free at boot. Only
	// meaningful for IsolationBarrier / IsolationVolume tenants.
	BarrierAutoUnseal bool      `json:"barrier_auto_unseal,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`

	// IsolationPolicy is the tenant's own, self-selected isolation policy:
	// inherit (default, the cluster floor decides) or strict (tighten-only;
	// see pkg/tenant/isolation_policy.go and
	// docs/multi-tenancy/architecture.md "The isolation policy").
	IsolationPolicy TenantIsolationPolicy `json:"isolation_policy,omitempty"`

	// Description is free text describing the tenant, at most
	// MaxDescriptionBytes. Empty when never set; a record written before
	// the field existed decodes with it empty.
	Description string `json:"description,omitempty"`

	// Metadata is a caller-defined string map (labels, owner, cost centre),
	// bounded by MaxMetadataEntries, MaxMetadataKeyBytes and
	// MaxMetadataValueBytes. Nil when never set or cleared; a record
	// written before the field existed decodes with it nil.
	Metadata map[string]string `json:"metadata,omitempty"`

	// Status is the tenant's operational status, StatusActive once created,
	// or StatusSuspended for a held create (WithCreateSuspended).
	// Only StatusActive reads as active (Status.IsActive); a record written
	// before the field existed decodes with it empty and fails closed.
	Status Status `json:"status,omitempty"`

	// RegistrationMode is the tenant's own account registration mode,
	// invite_only or open; empty means the tenant inherits the node
	// default (auth.registration_mode). EffectiveRegistrationMode resolves
	// the mode that governs Register. A record written before the field
	// existed decodes with it empty and inherits.
	RegistrationMode RegistrationMode `json:"registration_mode,omitempty"`

	// Refusal is set, by ListTenants only, on a tenant this node will not
	// serve: its volume pool or catalog Assignment does not resolve on this
	// node (e.g. the pool failed to open, or the Assignment is missing or
	// invalid). Such a tenant is still listed, so it can be seen and
	// deleted, but nothing opens its data, and no local path is resolved
	// for it. One such tenant never fails ListTenants as a whole. Never
	// persisted.
	Refusal error `json:"-"`
}

// CreateTenantOption configures optional CreateTenant behavior. Options are
// applied left to right; later options override earlier ones.
type CreateTenantOption func(*createTenantConfig)

// createTenantConfig accumulates the resolved CreateTenant options.
type createTenantConfig struct {
	// barrierAutoUnseal requests the system-managed auto-unseal key-management
	// mode for a dedicated-isolation tenant. Default false (self-managed).
	barrierAutoUnseal bool

	// volumePool is the caller-requested named volume pool (WithVolumePool).
	// Empty means "no preference": the tenant's default pool (the first
	// entry of its AllowedVolumePools) is used.
	volumePool string

	// isolationPolicy is the tenant's requested isolation-policy opt-in
	// (WithIsolationPolicy). Empty (TenantIsolationPolicyInherit) is the
	// default: the cluster floor alone decides the tenant's effective
	// policy.
	isolationPolicy TenantIsolationPolicy

	// firstAdmin binds the new tenant's first Admin principal once the
	// record has committed (WithFirstAdmin). CreateTenant refuses a create
	// with none unless FirstAdminExempt holds (requireFirstAdmin).
	firstAdmin FirstAdminBinder

	// provisionFence commits a provision fence with the record
	// (WithProvisionFence).
	provisionFence bool

	// createSuspended ends the create StatusSuspended instead of
	// StatusActive (WithCreateSuspended). It needs a firstAdmin.
	createSuspended bool
}

// WithIsolationPolicy opts the new tenant into TenantIsolationPolicyStrict
// regardless of the cluster floor. The policy governs isolated tenants only;
// a shared (prefix) tenant is never refused for asking.
func WithIsolationPolicy(p TenantIsolationPolicy) CreateTenantOption {
	return func(c *createTenantConfig) { c.isolationPolicy = p }
}

// WithBarrierAutoUnseal selects the tenant's barrier key-management mode. Pass
// true to opt into system-managed auto-unseal (entitlement-gated); the default
// (false) is the secure self-managed mode where the tenant admin holds the
// barrier key. Only meaningful for IsolationBarrier / IsolationVolume tenants.
func WithBarrierAutoUnseal(autoUnseal bool) CreateTenantOption {
	return func(c *createTenantConfig) { c.barrierAutoUnseal = autoUnseal }
}

// WithVolumePool selects the named volume pool (pkg/volume's catalog) an
// IsolationVolume or IsolationRaft tenant is placed on. The tenant must be
// entitled to it (quota.Entitlements.AllowedVolumePools); CreateTenant
// refuses otherwise with a *quota.EntitlementError naming
// "volume_pool:<name>". Leaving it unset uses the tenant's default pool,
// the first entry of its AllowedVolumePools; with none entitled, creation
// is refused the same way, naming "volume_pool:<none>".
//
// It is only meaningful for IsolationVolume and IsolationRaft tenants;
// CreateTenant refuses it for prefix/barrier isolation with a
// *DataRootIsolationTypeError. A barrier tenant is placed by the registry,
// and TenantInfo.VolumePool records where.
func WithVolumePool(name string) CreateTenantOption {
	return func(c *createTenantConfig) { c.volumePool = name }
}

// resolveCreateTenantOptions folds the variadic options into a config.
func resolveCreateTenantOptions(opts []CreateTenantOption) createTenantConfig {
	var cfg createTenantConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// EffectiveIsolationType returns the tenant's isolation type, defaulting
// to IsolationPrefix for tenants created before this field existed (and
// for tenants created with an unspecified isolation type). Barrier
// isolation is strictly opt-in: a legacy/empty isolation type routes IAM
// data to the shared system store, matching the StoreResolver's
// fail-open-to-shared migration behaviour for prefix tenants.
func (t *TenantInfo) EffectiveIsolationType() IsolationType {
	if t.IsolationType == "" {
		return IsolationPrefix
	}
	return t.IsolationType
}

// TenantPatch carries the mutable fields that may be changed via UpdateTenant.
// Zero-value fields are ignored; only non-zero fields are applied.
type TenantPatch struct {
	// Name, when non-empty, replaces the tenant's display name.
	Name string

	// IsolationType, when non-empty, changes the isolation strategy.
	// The caller is responsible for ensuring the tenant has no data
	// before changing the isolation type (the service enforces this).
	IsolationType IsolationType

	// IsolationPolicy, when non-empty, changes the tenant's own
	// isolation-policy opt-in. Tighten-only: TenantIsolationPolicyInherit ->
	// TenantIsolationPolicyStrict is the only legal transition; the reverse
	// is refused with *IsolationPolicyChangeError. The policy governs
	// isolated tenants only, so a shared (prefix) tenant is never refused.
	IsolationPolicy TenantIsolationPolicy

	// Description, when non-nil, replaces the tenant's description; a
	// pointer to "" clears it. At most MaxDescriptionBytes of UTF-8.
	Description *string

	// Metadata, when non-nil, replaces the tenant's whole metadata map; a
	// non-nil empty map clears it. Bounded by MaxMetadataEntries,
	// MaxMetadataKeyBytes and MaxMetadataValueBytes; keys are non-empty.
	Metadata map[string]string

	// Status, when non-nil, moves the tenant to that status. The move is
	// validated against the transition table: an unknown status is refused
	// with *InvalidStatusError, a move the table does not allow with
	// *StatusTransitionError.
	Status *Status

	// RegistrationMode, when non-empty, sets the tenant's account
	// registration mode: invite_only or open stores that value, inherit
	// clears it so the tenant follows the node default. Any other value is
	// ErrInvalidRegistrationMode; open on the system tenant is
	// ErrSystemTenantRegistrationOpen.
	RegistrationMode RegistrationMode
}

// TenantServicer defines the interface for tenant lifecycle management
// including metadata CRUD and per-tenant barrier operations.
type TenantServicer interface {
	// CreateTenant creates a new tenant with the given ID, name, and
	// isolation type. When isolationType is empty, IsolationPrefix is
	// used (barrier isolation is opt-in). Registers barrier-isolated
	// tenants in the barrier registry and persists metadata. Optional
	// CreateTenantOptions select the barrier key-management mode (see
	// WithBarrierAutoUnseal); the default is self-managed. They also name
	// the first admin (WithFirstAdmin) and may hold the tenant, which then
	// ends the create StatusSuspended (WithCreateSuspended).
	CreateTenant(ctx context.Context, id, name string, isolationType IsolationType, opts ...CreateTenantOption) (*TenantInfo, error)

	// GetTenant retrieves tenant metadata by ID.
	GetTenant(ctx context.Context, tenantID string) (*TenantInfo, error)

	// ListTenants returns metadata for all registered tenants.
	ListTenants(ctx context.Context) ([]TenantInfo, error)

	// DeleteTenant removes a tenant from the barrier registry and
	// deletes its metadata from storage.
	DeleteTenant(ctx context.Context, tenantID string) error

	// CreateUndoer undoes a create that did not complete, which is not a
	// deletion; see CreateUndoer.
	CreateUndoer

	// ListDeletedTenants returns one page of retired tenant ids with their
	// deletion records, in ascending id order: a paged range read over the
	// tombstone prefix. pageSize 0 means DefaultDeletedTenantsPageSize and
	// is capped at MaxDeletedTenantsPageSize; pageToken is the previous
	// page's NextPageToken, or empty for the first page.
	ListDeletedTenants(ctx context.Context, pageToken string, pageSize int) (*DeletedTenantsPage, error)

	// ReconcileDeletedTenants removes, from THIS node, the on-disk residue of
	// every retired tenant id, never touching a directory a live tenant
	// claims. It is node-local by nature: each replica reclaims its own disk.
	ReconcileDeletedTenants(ctx context.Context) (*ReconcileReport, error)

	// UpdateTenant applies a partial update to an existing tenant.
	// Changing the IsolationType on a tenant that has data returns
	// ErrTenantHasData (409 Conflict). The caller must migrate or
	// delete tenant data first.
	UpdateTenant(ctx context.Context, tenantID string, patch TenantPatch) (*TenantInfo, error)

	// UpdateQuotas updates the resource quotas for a tenant and
	// persists the change to the metadata store.
	UpdateQuotas(ctx context.Context, tenantID string, quotas *quota.Quotas) (*TenantInfo, error)

	// UpdateEntitlements updates the feature entitlements for a tenant and
	// persists the change to the metadata store. A nil entitlements pointer
	// returns ErrNilEntitlements.
	UpdateEntitlements(ctx context.Context, tenantID string, entitlements *quota.Entitlements) (*TenantInfo, error)

	// CheckBarrierMode returns nil if the tenant may use the given barrier
	// sealing strategy: dedicated modes are gated by AllowedBarrierModes, the
	// shared system-barrier option by SystemBarrierQuota. The system tenant is
	// exempt. Returns a *quota.EntitlementError otherwise.
	CheckBarrierMode(ctx context.Context, tenantID string, mode seal.StrategyID) error

	// IncrementQuotaUsage increments the current-usage counter for the given
	// resource by delta (must be > 0) and persists the change. It returns
	// QuotaExceededError when the resulting usage would exceed the configured
	// limit for that resource. Callers should call this before creating a
	// resource and roll back on error.
	IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error)

	// DecrementQuotaUsage decrements the current-usage counter for the given
	// resource by delta (must be > 0) and persists the change. The counter
	// is clamped to zero (never negative). Callers should call this after
	// successfully deleting a resource.
	DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error)

	// GetQuotaUsage returns the current-usage value for the given resource
	// and tenant without modifying any state.
	GetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error)

	// TenantBarrierInit initializes the per-tenant barrier with a
	// caller-supplied passphrase using the default passphrase strategy.
	// It is equivalent to calling TenantBarrierInitWithStrategy with
	// seal.StrategyPassphrase. The threshold and shares parameters are
	// reserved for Shamir secret-sharing configuration. An empty
	// passphrase is rejected; there is no derived credential fallback.
	// passphrase is []byte, matching TenantBarrierUnseal's key, because a
	// Go string cannot be zeroized. It is borrowed for the call and never
	// retained, so the caller is free to wipe it on return.
	TenantBarrierInit(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) (*TenantBarrierInitResult, error)

	// TenantBarrierInitWithStrategy initializes the per-tenant barrier
	// using an explicitly selected seal strategy, resolved for this node
	// through the injected seal.BarrierKeyProvider (WithBarrierKeyProvider).
	// When strategyID is empty or equals seal.StrategyPassphrase the
	// behaviour is identical to TenantBarrierInit. A strategy the provider
	// does not know returns InvalidStrategyError; the default provider
	// knows only the software strategies go-qrdb owns (passphrase, none),
	// and Shamir takes its own path. Whether a passphrase is required
	// follows the credential the provider declares.
	// passphrase is a borrow the caller may wipe on return; see
	// TenantBarrierInit.
	// roster, when non-nil and non-empty, names the inline Shamir officer
	// roster to validate and register atomically with initialization; it
	// is refused with RosterRequiresShamirError on any strategy but
	// Shamir, and ignored (nil-equivalent) there.
	// opts pass the barrier owner's KeyRef (WithBarrierKeyRef) to the
	// provider.
	TenantBarrierInitWithStrategy(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int, strategyID seal.StrategyID, roster *TenantBarrierShamirRoster, opts ...TenantBarrierInitOption) (*TenantBarrierInitResult, error)

	// TenantBarrierInitBegin returns the init statement a tenant barrier's
	// administrator signs away from the node, and the single-use reference
	// TenantBarrierInitComplete redeems it with: the two-phase signed init a
	// remote transport carries, where no crypto.Signer reaches this process.
	TenantBarrierInitBegin(ctx context.Context, req *TenantBarrierInitBeginRequest) (*TenantBarrierInitBeginResult, error)

	// TenantBarrierInitComplete redeems a begun statement with the
	// administrator's detached signature over it and initializes the
	// barrier under the signed statement.
	TenantBarrierInitComplete(ctx context.Context, req *TenantBarrierInitCompleteRequest) (*TenantBarrierInitResult, error)

	// TenantBarrierUnseal unseals the per-tenant barrier using the
	// caller-supplied key material. There is no derived credential
	// fallback: empty key material is rejected with ErrEmptyPassphrase,
	// except for a barrier initialized with seal.StrategyNone, which has no
	// key and opens without one.
	TenantBarrierUnseal(ctx context.Context, tenantID string, key []byte) error

	// TenantBarrierSeal seals the per-tenant barrier, returning it to the
	// sealed state. Subsequent reads and writes against the tenant's
	// namespace fail until the barrier is unsealed again.
	TenantBarrierSeal(ctx context.Context, tenantID string) error

	// TenantBarrierStatus returns the current state of the per-tenant
	// barrier (sealed/initialized flags, active strategy, hardware-backing).
	TenantBarrierStatus(ctx context.Context, tenantID string) (*TenantBarrierStatus, error)

	// TenantBarrierOfficerRegister enrols a share holder (Security Officer
	// or key custodian) for the named tenant's barrier. The CA issues the
	// holder a certificate; no share is produced at this step. Holders are
	// enrolled before a Shamir initialization so each receives a share.
	TenantBarrierOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error)

	// TenantBarrierOfficerList returns every holder of the named tenant's
	// barrier with its claim state.
	TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error)

	// TenantBarrierShareClaimBegin issues the claim nonce to a holder
	// presenting its enrolled certificate.
	TenantBarrierShareClaimBegin(ctx context.Context, tenantID, username, callerCertThumbprint string) (*ceremony.ChallengeResponse, error)

	// TenantBarrierShareClaimComplete delivers the holder's share envelope
	// exactly once.
	TenantBarrierShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, callerCertThumbprint string) (*ceremony.ShareClaimResult, error)

	// TenantBarrierQuorumBegin issues the factor challenge a holder answers
	// to submit a share to op (unseal, seal or rekey) on the tenant barrier.
	TenantBarrierQuorumBegin(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error)

	// TenantBarrierQuorumSubmit counts one authenticated holder's share
	// toward the tenant barrier's round for sub.Op.
	TenantBarrierQuorumSubmit(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error)

	// TenantBarrierRekeyStart opens a rekey round on the tenant barrier.
	TenantBarrierRekeyStart(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error)

	// TenantBarrierOfficerRevoke revokes a tenant holder through a
	// quorum-gated rekey that excludes them.
	TenantBarrierOfficerRevoke(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error)
}

// TenantBarrierStatus reports the current state of a per-tenant barrier.
// It mirrors seal.BarrierStatus while adding the tenant identifier and an
// Initialized flag for callers that distinguish "never initialized" from
// "initialized and sealed".
type TenantBarrierStatus struct {
	// TenantID is the tenant whose barrier is being reported on.
	TenantID string `json:"tenant_id"`

	// Sealed is true when the tenant barrier is in sealed state.
	Sealed bool `json:"sealed"`

	// Initialized is true when the tenant barrier has been registered and
	// initialized at least once.
	Initialized bool `json:"initialized"`

	// Strategy identifies the active sealing strategy (e.g. "software",
	// "shamir", "pkcs11").
	Strategy string `json:"strategy"`

	// HardwareBacked is true when the active strategy uses dedicated
	// cryptographic hardware.
	HardwareBacked bool `json:"hardware_backed"`

	// ShamirThreshold is the minimum number of Shamir shares required to
	// unseal this tenant barrier. Zero when the active strategy is not Shamir.
	ShamirThreshold int `json:"shamir_threshold,omitempty"`

	// ShamirTotal is the total number of Shamir shares generated at
	// initialization. Zero when the active strategy is not Shamir.
	ShamirTotal int `json:"shamir_total,omitempty"`

	// ClusterSeal is the tenant barrier's cluster seal state as this node
	// sees it. Never nil.
	ClusterSeal *clusterseal.Report `json:"cluster_seal"`

	// KeyFingerprint names this node's own key of the barrier without
	// revealing it (seal.StorageBarrier.KeyFingerprint): every node serving
	// the barrier holds its own key, so every node reports a different one.
	// Empty while the barrier is sealed, holds no lasting key, or cannot be
	// read.
	KeyFingerprint string `json:"key_fingerprint,omitempty"`

	// Nodes are the nodes serving the barrier, each holding its own key, with
	// the API endpoints a client fans a barrier init out to. Empty where the
	// node cannot list them, or serves the barrier alone.
	Nodes []BarrierNode `json:"nodes,omitempty"`

	// KeyProvider is the outcome of this node's last request to the barrier
	// key provider for a barrier whose owner named a key reference. Nil for
	// any other barrier, and until this node has asked since it started.
	KeyProvider *BarrierKeyProviderStatus `json:"key_provider,omitempty"`
}

// BarrierKeyProviderStatus is how this node's last request to the barrier key
// provider ended. It never carries the reason a provider gives for a refusal:
// that goes to the node's log only.
type BarrierKeyProviderStatus struct {
	// Outcome is a seal.BarrierKeyOutcome: "released", "refused" or
	// "unavailable". Two more say the barrier's key-reference marker keeps
	// it sealed without the provider being asked: "statement-missing" (the
	// stored init statement is gone or names other terms) and
	// "marker-unreadable" (the marker cannot be read); Custody and
	// AttemptedAt then stay those of the last provider attempt, if any.
	Outcome string `json:"outcome"`

	// Custody is who can release the key (seal.Custody) as the provider
	// declared at its last release. Empty until a release.
	Custody string `json:"custody,omitempty"`

	// AttemptedAt is when the last provider request was made, in UTC, to
	// the second; zero, and omitted, when no request was made.
	AttemptedAt time.Time `json:"attempted_at,omitzero"`
}

// TenantBarrierInitResult reports the outcome of a per-tenant barrier
// initialization. For the Shamir strategy it carries the threshold, total, and
// the number of officer shares sealed to ceremony enclaves. Share material is
// never present here; Security Officers retrieve their shares via the
// TenantBarrierShareClaimBegin / TenantBarrierShareClaimComplete flow.
type TenantBarrierInitResult struct {
	// TenantID is the tenant whose barrier was initialized.
	TenantID string `json:"tenant_id"`

	// Strategy is the seal strategy the barrier was initialized with.
	Strategy string `json:"strategy"`

	// Threshold is the minimum number of shares required to unseal. Zero for
	// non-Shamir strategies.
	Threshold int `json:"threshold,omitempty"`

	// TotalShares is the total number of shares generated. Zero for non-Shamir
	// strategies.
	TotalShares int `json:"total_shares,omitempty"`

	// ShareCount is the number of shares successfully sealed to officer enclaves.
	// Equals TotalShares when all officers are enrolled; may be less when
	// enrollment is still in progress. Zero for non-Shamir strategies.
	ShareCount int `json:"share_count,omitempty"`

	// Holders carries the certificate issued to each officer in an inline
	// Shamir roster, in roster order. Empty when no roster was supplied
	// (the pre-enrolled-holders path).
	Holders []TenantBarrierHolderCert `json:"holders,omitempty"`

	// UnsealKeyCheck and Roster are the check value of the Shamir unseal key
	// and the encoded holder roster it was split to. A Shamir init is two
	// requests: the first returns them with the barrier still sealed, the
	// owner signs them into the init statement, and the second, carrying
	// that statement, keys the barrier. Empty for non-Shamir strategies.
	UnsealKeyCheck []byte `json:"unseal_key_check,omitempty"`
	Roster         []byte `json:"roster,omitempty"`

	// AdminPending reports that the init committed but the tenant's first
	// admin, onboarded before the barrier existed, is not created yet: a
	// Shamir init unseals only the node that served it, and the tenant's
	// home group completes the admin once holders have unsealed enough of
	// the other nodes for it to elect a leader; any other init answered
	// before its completion finished, at the request's deadline, while the
	// completion carries on as the node's work. The pending record stays,
	// and the next unseal, quorum unseal or status read completes it.
	AdminPending bool `json:"admin_pending,omitempty"`
}

// TenantBarrierHolderCert is the certificate issued to one officer of an
// inline Shamir roster, registered atomically with the tenant barrier's own
// initialization.
type TenantBarrierHolderCert struct {
	// Username is the holder's enrolled principal name.
	Username string `json:"username"`

	// Role is the holder's policy role.
	Role string `json:"role"`

	// CertPEM is the PEM-encoded certificate the CA issued, to be
	// delivered to the holder out of band.
	CertPEM string `json:"cert_pem"`
}

// TenantService manages multi-tenant lifecycle including metadata CRUD
// and per-tenant barrier operations. It delegates barrier lifecycle to
// the BarrierRegistry and persists tenant metadata in a StorageBackend.
type TenantService struct {
	store            seal.StorageBackend
	registry         *seal.BarrierRegistry
	tenantCeremonies *ceremony.ScopedCeremonyRegistry
	// keyProvider resolves the strategy that seals this node's key for a
	// tenant barrier; see WithBarrierKeyProvider. Never nil.
	keyProvider seal.BarrierKeyProvider
	// keyRefMarkers is this node's own system store, the registry's system
	// barrier (node-local, never replicated), which holds the key-reference
	// markers (barrier_key_ref_marker.go). store is replicated tenant
	// metadata in a cluster and must never hold one.
	keyRefMarkers seal.StorageBackend
	// nodeID names this node to keyProvider; see WithNodeID.
	nodeID string
	// keyAttempts holds the outcome of the last provider request per tenant
	// barrier with a key reference, for TenantBarrierStatus.
	keyAttempts   barrierKeyAttempts
	holderDeps    *ceremony.HolderDeps
	defaultQuotas *quota.Quotas
	defaultEnts   *quota.Entitlements
	roleSeeder    RoleSeeder

	// volumeAllocator reserves and resolves an IsolationVolume / IsolationRaft
	// tenant's named volume pool and tenant-relative path (pkg/volume's
	// catalog, injected via WithVolumeAllocator). CreateTenant reserves
	// before registering the tenant's barrier; DestroyTenant (through
	// seal.BarrierRegistry.DropTenantRecords) releases it.
	volumeAllocator volume.Allocator

	// reservedDataRoots are additional filesystem roots the deleted-tenant
	// reconcile's residue guard must never remove or nest a removal inside --
	// principally the daemon's own system data dir, beyond the volume-pool
	// base paths (resolved from the registry) and existing tenants' resolved
	// directories. See WithReservedDataRoots.
	reservedDataRoots []string

	// teardownSeams carries DeleteTenant's three optional dependencies; see
	// teardown.go for why each is an interface rather than a dependency. All
	// three are optional: a composition that wires none still retires the id,
	// which is the security half of a delete.
	teardownSeams

	// isolationChangeGuard carries UpdateTenant's data probe; see
	// isolation_change.go.
	isolationChangeGuard
	// statusAuditHook carries UpdateTenant's status-change auditor; see
	// status_audit.go.
	statusAuditHook
	// perNodeBarrierKeysGate refuses an isolated tenant until every node
	// initialises its own barrier key; see WithPerNodeBarrierKeysGate.
	perNodeBarrierKeysGate
	// tenantUndoGate decides whether an undone create may release its id;
	// see WithTenantUndoGate.
	tenantUndoGate
	// isolationFloorGate decides whether the cluster isolation floor may
	// change; see WithIsolationFloorGate.
	isolationFloorGate
	// undoAckHolds withholds this node's acknowledgement of an undone id
	// while rollbackRegistration destroys what a create provisioned for it.
	undoAckHolds undoAckHolds
	// barrierInitClaims claims a tenant barrier's signed init statement before
	// this node generates its key; see WithBarrierInitBook.
	barrierInitClaims
	// barrierFanOut lists the nodes a client fans a barrier init out to;
	// see SetBarrierNodeSource.
	barrierFanOut
	// moveReplicaNodes lists a tenant's replica nodes for AdmitTenantMove;
	// see volume_move.go.
	moveReplicaNodes
	// runtimeCloser stops what this node runs for a tenant before
	// ReconcileDeletedTenants removes its directories; see ResidueWiring.
	runtimeCloser atomic.Pointer[runtimeCloserBox]

	// sealer makes a tenant seal cluster-wide once the cluster has activated
	// cluster-seal; nil seals on this node only. See WithClusterSealer.
	sealer clusterseal.Sealer

	// removeAll removes one reclaimed directory; the registry's
	// RemoveDataRoot in every composition, which empties a mount point rather
	// than failing on it. It is a field so a test can make a removal fail and
	// prove a second pass still finds the directory.
	removeAll func(ctx context.Context, path string) error

	logger *slog.Logger

	// barrierReady runs whenever a tenant's barrier is known to be usable;
	// see WithBarrierReadyHook.
	barrierReady BarrierReadyHook
}

// TenantServiceOption configures optional TenantService dependencies.
type TenantServiceOption func(*TenantService)

// BarrierReadyHook is told that tenantID's barrier is initialized and, as far
// as this node knows, unsealed: the tenant's identity records -- kept behind
// that barrier for a dedicated-isolation tenant -- may now be readable. It
// must be idempotent and cheap when it has nothing to do, and it reports its
// own failures. It runs inside the request that raised it and returns what
// failed: a barrier initialization fails with that error, so its caller never
// proceeds on an init whose follow-up work is missing; an unseal or status
// read has served its purpose whatever the hook returns, and the next one
// retries it. The barrier operation itself is never undone. mode says how
// long the hook may work at it.
type BarrierReadyHook func(ctx context.Context, tenantID string, mode AdminCompletion) error

// AdminCompletion says how a BarrierReadyHook completes a tenant's pending
// first admin.
type AdminCompletion int

const (
	// AdminCompletionWithin lets the hook retry within its own bounds until
	// the admin is complete: a non-Shamir barrier init answers once the
	// admin is usable, or ErrTenantAdminPending at the caller's deadline
	// while the completion carries on, and every node serving the barrier unseals it from
	// its own key, so the tenant's home group elects a leader unaided. An
	// unseal or status read runs the hook this way too.
	AdminCompletionWithin AdminCompletion = iota

	// AdminCompletionOnce asks for one attempt on the caller's context. A
	// Shamir barrier init and a holder quorum unseal run the hook this way:
	// each unseals only the node
	// that served it, so the tenant's home group can elect a leader only
	// once holders have unsealed the other nodes. The hook returns
	// ErrTenantAdminPending when the home group cannot complete the admin
	// yet, and the unseal, quorum unseal and status reads that follow do.
	AdminCompletionOnce
)

// WithBarrierReadyHook registers a hook run after a tenant barrier is
// initialized, after it is unsealed -- by key material (TenantBarrierUnseal)
// or by the holder submission that completes an unseal quorum
// (TenantBarrierQuorumSubmit) -- and on every status read that finds it
// initialized and unsealed -- the last so that a hook that failed (or found
// the identity records still unreadable) is retried by the status polling a
// tenant admin's tooling already does. qrdb's composers register
// bootstrap.CompletePendingTenantAdmin here: a tenant onboarded before its
// barrier existed gets its first admin's account the moment it can.
func WithBarrierReadyHook(h BarrierReadyHook) TenantServiceOption {
	return func(s *TenantService) { s.barrierReady = h }
}

// barrierReadyAfterInit runs the barrier-ready hook, if any, for a barrier
// initialization and returns its error, which fails the initialization.
func (s *TenantService) barrierReadyAfterInit(ctx context.Context, tenantID string, mode AdminCompletion) error {
	if s.barrierReady == nil {
		return nil
	}
	return s.barrierReady(ctx, tenantID, mode)
}

// notifyBarrierReady runs the barrier-ready hook, if any, after an unseal or
// a status read. Its error is the hook's to report: the operation succeeded
// regardless, and the next unseal or status read runs the hook again.
func (s *TenantService) notifyBarrierReady(ctx context.Context, tenantID string) {
	if s.barrierReady != nil {
		_ = s.barrierReady(ctx, tenantID, AdminCompletionWithin)
	}
}

// HomeLeadershipGained runs the barrier-ready hook, if any, when this node
// has become ready to lead tenantID's home group and the tenant's barrier is
// initialized and unsealed here. A pending first admin is completed only on
// the home group's leader, so an init or unseal served by another node leaves
// it for this trigger. Like an unseal's, the hook's error is the hook's to
// report, and the pending record stays for the next trigger. It is a node's
// own trigger, not a request, so it carries no caller scope.
func (s *TenantService) HomeLeadershipGained(ctx context.Context, tenantID string) {
	if s.barrierReady == nil || tenantID == "" {
		return
	}
	st, err := s.registry.TenantStatus(tenantID)
	if err != nil || st.InitializedAt.IsZero() || st.Sealed {
		return
	}
	s.notifyBarrierReady(ctx, tenantID)
}

// WithBarrierKeyProvider injects the seam through which this node obtains the
// strategy that seals its own key for a tenant barrier
// (seal.BarrierKeyProvider). Without it, the default provider over
// seal.NewDefaultStrategyRegistry resolves only the software strategies
// go-qrdb owns (passphrase, none).
func WithBarrierKeyProvider(p seal.BarrierKeyProvider) TenantServiceOption {
	return func(s *TenantService) { s.keyProvider = p }
}

// WithNodeID names this node to the BarrierKeyProvider: every node seals its
// own key for a barrier, and a provider may resolve a per-node key from it.
func WithNodeID(id string) TenantServiceOption {
	return func(s *TenantService) { s.nodeID = id }
}

// TenantBarrierInitOption configures one TenantBarrierInitWithStrategy call.
type TenantBarrierInitOption func(*tenantBarrierInitOptions)

// tenantBarrierInitOptions is what the TenantBarrierInitOptions set.
type tenantBarrierInitOptions struct {
	keyRef string
	// statement is the owner's encoded init statement; see WithInitStatement.
	statement []byte
	// shamirSplit is the prepared split a Shamir init's second request
	// completes; see WithPreparedShamir.
	shamirSplit *preparedShamirSplit
}

// preparedShamirSplit is the roster and unseal key check value the first
// request of a Shamir init returned, echoed back by the second.
type preparedShamirSplit struct {
	roster []byte
	check  []byte
}

// matches refuses an echoed split other than the one the first request
// prepared, before the owner's statement is claimed for it: a claim spent on
// a request the barrier then refuses would leave the init unable to finish.
func (p *preparedShamirSplit) matches(prepared *seal.ShamirInitParams) error {
	if !bytes.Equal(p.check, prepared.UnsealKeyCheck) {
		return &seal.PreparedShamirMismatchError{Field: "unseal key check"}
	}
	if !bytes.Equal(p.roster, prepared.Roster) {
		return &seal.PreparedShamirMismatchError{Field: "roster"}
	}
	return nil
}

// WithPreparedShamir marks a Shamir init as its second request: it completes
// the split the first request prepared on this node, whose encoded roster and
// unseal key check value it echoes. A split other than the prepared one is
// refused (seal.PreparedShamirMismatchError). The owner's statement, when the
// request carries one, must sign the same split; a tenant whose init requires
// a statement is refused without one (InitStatementRequiredError). Both empty
// is the first request, which every transport's wire carries the same way,
// and leaves the init as it was.
func WithPreparedShamir(roster, check []byte) TenantBarrierInitOption {
	return func(o *tenantBarrierInitOptions) {
		if len(roster) == 0 && len(check) == 0 {
			return
		}
		o.shamirSplit = &preparedShamirSplit{roster: roster, check: check}
	}
}

// WithBarrierKeyRef passes the barrier owner's opaque key reference to the
// BarrierKeyProvider (seal.BarrierKeyRequest.KeyRef): the key, which the owner
// controls, that wraps this node's barrier key. go-qrdb never interprets it.
func WithBarrierKeyRef(ref string) TenantBarrierInitOption {
	return func(o *tenantBarrierInitOptions) { o.keyRef = ref }
}

// TenantBarrierInitSettings is what a set of TenantBarrierInitOptions
// resolves to. A TenantServicer implemented outside this package, or a
// decorator over one, reads the options it was passed through it.
type TenantBarrierInitSettings struct {
	// KeyRef is the barrier owner's key reference (WithBarrierKeyRef).
	KeyRef string
	// InitStatement is the owner's encoded init statement (WithInitStatement).
	InitStatement []byte
	// PreparedRoster and PreparedUnsealKeyCheck are the split a Shamir init's
	// second request echoes (WithPreparedShamir); both are nil on any other
	// request.
	PreparedRoster         []byte
	PreparedUnsealKeyCheck []byte
}

// ResolveTenantBarrierInitOptions applies opts in order and returns the
// settings they make.
func ResolveTenantBarrierInitOptions(opts ...TenantBarrierInitOption) TenantBarrierInitSettings {
	var o tenantBarrierInitOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	settings := TenantBarrierInitSettings{KeyRef: o.keyRef, InitStatement: o.statement}
	if o.shamirSplit != nil {
		settings.PreparedRoster = o.shamirSplit.roster
		settings.PreparedUnsealKeyCheck = o.shamirSplit.check
	}
	return settings
}

// WithTenantHolderDeps injects the share-holder dependencies (the ceremony CA,
// the SPIFFE trust domain and the factor registry) used when lazily
// constructing per-tenant ScopedCeremonyService instances. Without them
// Shamir tenant barriers have no holder authority, and Shamir initialization
// and every holder operation fail with ErrCeremonyDistributorNotConfigured.
func WithTenantHolderDeps(deps ceremony.HolderDeps) TenantServiceOption {
	return func(s *TenantService) { s.holderDeps = &deps }
}

// RoleSeeder seeds a newly created tenant's built-in roles. CreateTenant
// calls it, for isolation types whose IAM store is reachable in the SAME
// operation (prefix and system tenants share the system store; a
// dedicated-isolation tenant's own store may not exist -- or be unsealed --
// yet, so it is left to a later `roles reconcile`, exactly as before), so
// the tenant admin can act immediately instead of needing a separate
// reconcile call first (docs/identity-rbac/architecture.md: "each tenant
// seeds its own built-in roles").
//
// This is an interface, not a direct pkg/role dependency, because pkg/role
// already imports pkg/tenant (ReconcileBuiltInRoles's own tenant-scoping);
// the reverse import would cycle. The composer satisfies it with a thin
// adapter over the ALREADY-constructed, non-tenant-routed role.RoleServicer
// (role.NewStore(authStore)) -- the one instance guaranteed to exist before
// TenantService itself does, which is also exactly the correct one for a
// prefix tenant, whose IAM lives in that same shared store either way.
type RoleSeeder interface {
	// ReconcileBuiltInRoles seeds tenantID's built-in roles, creating any
	// that are missing. Idempotent: a tenant that already has them is a
	// no-op.
	ReconcileBuiltInRoles(ctx context.Context, tenantID string) error
}

// WithRoleSeeder injects the RoleSeeder CreateTenant uses to seed a new
// prefix or system tenant's built-in roles in the same operation. Without
// it, CreateTenant behaves as before: a tenant has no roles until its first
// `roles reconcile`.
func WithRoleSeeder(seeder RoleSeeder) TenantServiceOption {
	return func(s *TenantService) { s.roleSeeder = seeder }
}

// WithReservedDataRoots registers additional filesystem roots the
// deleted-tenant reconcile's residue guard must never remove or nest a
// removal inside. Volume-pool base paths and existing tenants' resolved
// directories are always checked automatically; this option threads in
// locations the tenant service cannot otherwise discover — principally the
// daemon's system data dir. Empty paths are ignored; the rest are cleaned.
// Overlap is equal-or-ancestor in either direction.
func WithReservedDataRoots(paths ...string) TenantServiceOption {
	return func(s *TenantService) {
		for _, p := range paths {
			if p != "" {
				s.reservedDataRoots = append(s.reservedDataRoots, filepath.Clean(p))
			}
		}
	}
}

// WithVolumeAllocator injects the catalog (pkg/volume.Catalog, typed as its
// narrower volume.Allocator seam) CreateTenant reserves an IsolationVolume
// / IsolationRaft tenant's pool placement through, and DestroyTenant
// releases it through. Without it, creating such a tenant fails with
// ErrPoolNotConfigured.
func WithVolumeAllocator(allocator volume.Allocator) TenantServiceOption {
	return func(s *TenantService) { s.volumeAllocator = allocator }
}

// WithDefaultQuotas injects the operator-configured default quotas applied to
// tenants whose own Quotas are nil. When unset, a nil-quota tenant uses the
// zero-value Quotas (all limits at system default).
func WithDefaultQuotas(q *quota.Quotas) TenantServiceOption {
	return func(s *TenantService) { s.defaultQuotas = q }
}

// WithDefaultEntitlements injects the operator-configured default entitlements
// applied to tenants whose own Entitlements are nil. When unset, the
// conservative built-in defaults (quota.DefaultEntitlements) are used.
func WithDefaultEntitlements(e *quota.Entitlements) TenantServiceOption {
	return func(s *TenantService) { s.defaultEnts = e }
}

// Compile-time interface checks.
var (
	_ TenantServicer           = (*TenantService)(nil)
	_ quota.QuotaProvider      = (*TenantService)(nil)
	_ quota.EntitlementChecker = (*TenantService)(nil)
)

// NewTenantService creates a new TenantService. The store parameter is
// used for persisting tenant metadata, and the registry manages the
// per-tenant barrier lifecycle. Optional TenantServiceOptions may be
// supplied; see WithBarrierKeyProvider.
func NewTenantService(
	store seal.StorageBackend,
	registry *seal.BarrierRegistry,
	logger *slog.Logger,
	opts ...TenantServiceOption,
) (*TenantService, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if registry == nil {
		return nil, ErrNilRegistry
	}
	if logger == nil {
		logger = slog.Default()
	}
	svc := &TenantService{
		store:            store,
		registry:         registry,
		keyRefMarkers:    registry.SystemBarrier(),
		tenantCeremonies: ceremony.NewScopedCeremonyRegistry(),
		removeAll:        registry.RemoveDataRoot,
		logger:           logger,
	}
	for _, o := range opts {
		o(svc)
	}
	if svc.keyProvider == nil {
		svc.keyProvider = seal.NewBarrierKeyProvider(nil)
	}
	return svc, nil
}

// CreateTenant creates a new tenant with the given ID, name, and isolation
// type. When isolationType is empty, IsolationPrefix is used (barrier
// isolation is strictly opt-in). It validates inputs, checks for duplicates,
// registers barrier-isolated tenants in the barrier registry with default
// configuration, and persists metadata in the storage backend.
func (s *TenantService) CreateTenant(ctx context.Context, id, name string, isolationType IsolationType, opts ...CreateTenantOption) (*TenantInfo, error) {
	cfg := resolveCreateTenantOptions(opts)
	if id == "" {
		return nil, ErrEmptyTenantID
	}
	if name == "" {
		return nil, ErrEmptyTenantName
	}
	if err := requireFirstAdmin(ctx, id, cfg.firstAdmin, cfg.createSuspended); err != nil {
		return nil, err
	}
	if err := validateNewTenantID(ctx, s.store, id); err != nil {
		return nil, err
	}
	// The metadata commit below must be atomic against the tombstone; a store
	// that cannot do that is refused before anything is provisioned.
	// A create with a provision fence commits through the guarded batch
	// instead, which holds the tombstone and the fence in the same condition.
	var fenced kvstore.FencedCreator
	var filling *fencedCreate
	var err error
	if cfg.provisionFence {
		filling, err = newFencedCreate(s.store, s.store.Get, id, cfg, s.logger)
	} else {
		fenced, err = fencedCreatorOf(s.store)
	}
	if err != nil {
		return nil, err
	}
	// A deleted id is retired, not released. This runs BEFORE every other
	// check and before any registration side effect, so a resurrection
	// attempt costs one read and changes nothing. It is a fast refusal only:
	// the guarantee is the fenced commit at the end. See tombstone.go.
	if err := checkTombstone(ctx, s.store.Get, id, s.undoActive()); err != nil {
		return nil, err
	}
	// Barrier isolation is strictly opt-in: an unspecified isolation type
	// defaults to logical-prefix isolation against the shared system store.
	if isolationType == "" {
		isolationType = IsolationPrefix
	}
	// The isolation policy governs isolated tenants only: a shared (prefix)
	// tenant is never refused by the cluster floor or by its own opt-in, and
	// an isolated tenant of any type may be strict, since every one has a
	// home store. Checked before any side effect.
	if cfg.isolationPolicy != "" && !cfg.isolationPolicy.Valid() {
		return nil, &InvalidIsolationPolicyError{Value: string(cfg.isolationPolicy)}
	}
	if err := s.admitIsolated(isolationType); err != nil {
		return nil, err
	}
	// The system tenant is structurally a prefix tenant: its IAM data must
	// remain in the shared store so bootstrap works while every tenant
	// barrier is still sealed. Reject barrier isolation for it. (External
	// creation of the system tenant is already blocked by the reserved-id
	// check above; this guards the internal-call bootstrap path too.)
	if id == tenantid.System && (isolationType == IsolationBarrier || isolationType == IsolationVolume || isolationType == IsolationRaft) {
		return nil, ErrSystemTenantMustBePrefix
	}

	// WithVolumePool names the pool a dedicated-isolation tenant should be
	// placed on; it is only meaningful for IsolationVolume / IsolationRaft,
	// which are the isolation types with a dedicated filesystem location at
	// all. Reject it up front for any other isolation type rather than
	// silently ignoring a caller's request.
	if cfg.volumePool != "" && isolationType != IsolationVolume && isolationType != IsolationRaft {
		return nil, &DataRootIsolationTypeError{TenantID: id, IsolationType: isolationType}
	}

	// Check for existing tenant metadata. Like the tombstone check this is a
	// fast refusal before provisioning; the fenced commit decides.
	key := metadataPrefix + id
	_, err = s.store.Get(ctx, key)
	if err == nil {
		return nil, existsOrFenced(ctx, s.store.Get, id, ErrTenantAlreadyExists)
	}
	if !errors.Is(err, seal.ErrSecretNotFound) {
		return nil, &StoreError{Op: "check-exists", Err: err}
	}

	// The create holds the id's acknowledgement from before the release
	// check until it commits or is rolled back (undoAckHolds). An undo of
	// the id that lands meanwhile cannot then be released, because it waits
	// for this node's acknowledgement, so the commit below still meets its
	// tombstone and refuses: no later generation's release lets this
	// create commit over what that generation's cleanup destroyed.
	unhold := s.undoAckHolds.hold(id)
	defer func() {
		if unhold != nil {
			s.reconcileDeferred(ctx, id, unhold())
		}
	}()

	// An undone id is released here, before anything is provisioned, and
	// never at the commit (undoRefusal): what a create provisions is keyed
	// by id alone, so it provisions only on an id no undo fences. A pending
	// undo refuses with nothing to roll back.
	if release := s.undoRelease(s.store); release != nil {
		if _, err := release(ctx, id); err != nil {
			return nil, err
		}
	}

	// Register a per-tenant barrier only for barrier-isolated tenants.
	// Prefix tenants share the system KVStore and need no barrier
	// registration — their IAM records are separated logically by the
	// tenant-scoped key segments the IAM stores already embed. A
	// barrier-isolated tenant gets a durable, independent backend from the
	// volume pool (RegisterBarrierTenant); a system-managed one is
	// initialized immediately so its DEK exists and it is ready to serve.
	// A system-managed (auto-unseal) barrier is entitlement-gated: the plan
	// must permit it explicitly. The secure default (self-managed) is always
	// allowed for any dedicated-isolation tenant.
	if cfg.barrierAutoUnseal && (isolationType == IsolationBarrier || isolationType == IsolationVolume || isolationType == IsolationRaft) {
		if err := s.CheckFeature(ctx, id, quota.FeatureSystemManagedBarrier); err != nil {
			return nil, err
		}
	}

	var volumePool string
	switch isolationType {
	case IsolationBarrier:
		pool, regErr := s.registerDedicatedBarrier(ctx, id, cfg.barrierAutoUnseal)
		if regErr != nil {
			return nil, existsOrFenced(ctx, s.store.Get, id, regErr)
		}
		volumePool = pool
	case IsolationVolume:
		// Entitlement plane: the tenant's plan (or the operator defaults, since
		// the metadata record does not exist yet) must permit volume isolation
		// and dedicated volume storage.
		if err := s.CheckIsolation(ctx, id, quota.IsolationModeVolume); err != nil {
			return nil, err
		}
		if err := s.CheckFeature(ctx, id, quota.FeatureVolumeStorage); err != nil {
			return nil, err
		}
		pool, regErr := s.reserveAndRegisterVolumeTenant(ctx, id, cfg)
		if regErr != nil {
			return nil, existsOrFenced(ctx, s.store.Get, id, regErr)
		}
		volumePool = pool
	case IsolationRaft:
		// Entitlement plane: the tenant's plan (or operator defaults, since the
		// metadata record does not exist yet) must permit raft isolation and the
		// dedicated-raft feature.
		if err := s.CheckIsolation(ctx, id, quota.IsolationModeRaft); err != nil {
			return nil, err
		}
		if err := s.CheckFeature(ctx, id, quota.FeatureDedicatedRaft); err != nil {
			return nil, err
		}
		// Allocation and registration are identical to IsolationVolume: each
		// per-database raft shard's state-machine data lands under
		// {poolRoot}/{id}/databases/{db} (encrypted under the tenant DEK), on
		// the SHARED system Host, started by the server-layer
		// RaftBackendFactory; only the barrier + pool placement are
		// provisioned here.
		pool, regErr := s.reserveAndRegisterVolumeTenant(ctx, id, cfg)
		if regErr != nil {
			return nil, existsOrFenced(ctx, s.store.Get, id, regErr)
		}
		volumePool = pool
	}

	now := time.Now().UTC()
	info := &TenantInfo{
		ID:                id,
		Name:              name,
		IsolationType:     isolationType,
		VolumePool:        volumePool,
		BarrierAutoUnseal: cfg.barrierAutoUnseal,
		IsolationPolicy:   cfg.isolationPolicy,
		CreatedAt:         now,
		Status:            initialStatus(cfg.firstAdmin),
		UpdatedAt:         now,
	}
	// A volume tenant runs exactly one local Raft group (its per-tenant Host),
	// shared by all of its databases. Record that one group in the usage
	// counter so MaxRaftGroups accounting is accurate; the entitlement plane
	// above is the gate for whether the tenant may use volume isolation at all.
	if isolationType == IsolationVolume {
		info.Quotas = &quota.Quotas{CurrentRaftGroups: 1}
	}

	data, err := json.Marshal(info)
	if err != nil {
		// Roll back barrier registration on marshal failure.
		_ = s.registry.UnregisterTenant(id)
		return nil, &StoreError{Op: "marshal", Err: err}
	}

	// Commit the record only while it AND the tombstone are absent, in one
	// atomic step. This, not the reads above, is what keeps a create racing a
	// delete of the same id from committing a live tenant under a retired id.
	if filling != nil {
		err = filling.commit(ctx, data, s.undoRefusal(s.store))
	} else {
		err = existsOrFenced(ctx, s.store.Get, id, commitCreate(ctx, fenced, s.store.Get, id, data, s.undoRefusal(s.store)))
	}
	if err != nil {
		// The hold passes to the rollback, which releases it only once
		// nothing it does can reach a later generation's records.
		held := unhold
		unhold = nil
		s.rollbackHeld(ctx, id, isolationType, err, held)
		return nil, err
	}
	// The platform's init statement is claimed only now: every node reads the
	// custody choice it is trusted by from the record just committed.
	if err := s.claimPlatformInit(ctx, info); err != nil {
		// The create has committed: as before binding a first admin below,
		// its hold on the id's acknowledgement is released first, so the
		// undo acknowledges its own cleanup at once.
		if unhold != nil {
			s.reconcileDeferred(ctx, id, unhold())
			unhold = nil
		}
		if filling != nil {
			// The tenant stays provisioning under its fence.
			return nil, errors.Join(err, filling.cleanupRefused())
		}
		s.undoCommittedCreate(ctx, id, err)
		return nil, err
	}

	s.logger.Info("tenant created",
		slog.String("tenant_id", id),
		slog.String("name", name),
		slog.String("isolation_type", string(isolationType)))

	// Seed the new tenant's built-in roles in this SAME operation, for the
	// isolation types whose IAM store is reachable right now: prefix tenants
	// (and the system tenant, structurally a prefix tenant too) share the
	// system store unconditionally. A dedicated-isolation tenant's own IAM
	// store may not exist yet (self-managed barrier, left sealed above) or
	// may need the barrier-aware ROUTED role service this plain seeder is
	// deliberately not (see RoleSeeder's doc comment) -- that case is left to
	// the operator's first `roles reconcile` exactly as before this fix.
	//
	// Best-effort by design, not rolled back on failure: the tenant record is
	// already durably committed above, and failing this whole call now would
	// report a tenant that demonstrably exists as "not created" -- worse than
	// a created tenant whose roles lag until a retried `roles reconcile`
	// (idempotent, already the documented recovery path for every tenant
	// created before this fix existed).
	if s.roleSeeder != nil && isolationType == IsolationPrefix {
		if seedErr := s.roleSeeder.ReconcileBuiltInRoles(ctx, id); seedErr != nil {
			s.logger.Error("tenant created but seeding its built-in roles failed; retry with `roles reconcile`",
				slog.String("tenant_id", id), slog.Any("error", seedErr))
		}
	}

	// The create has committed: its hold on the id's acknowledgement is
	// released before the first admin is bound, so an undo of this create
	// below acknowledges its own cleanup at once.
	if unhold != nil {
		s.reconcileDeferred(ctx, id, unhold())
		unhold = nil
	}
	end := createEndStatus(cfg.createSuspended)
	if filling != nil {
		err = filling.bindFirstAdmin(ctx, s, cfg.firstAdmin, info, end)
	} else {
		err = bindFirstAdmin(ctx, s.logger, cfg.firstAdmin, info, s.UndoCreateTenant, s.endCreate(end))
	}
	if err != nil {
		return nil, err
	}

	return info, nil
}

// volumeRegisterError maps a volume/raft barrier registration failure onto
// the tenant package's errors.
func (s *TenantService) volumeRegisterError(_ context.Context, id, op string, regErr error) error {
	if errors.Is(regErr, seal.ErrTenantAlreadyExists) {
		return ErrTenantAlreadyExists
	}
	return &BarrierError{TenantID: id, Op: op, Err: regErr}
}

// reserveAndRegisterVolumeTenant reserves id's capacity on its target
// volume pool and registers its barrier there, for IsolationVolume and
// IsolationRaft alike. It returns the pool name to record on the tenant's
// TenantInfo.
//
// The target pool is cfg.volumePool when set, otherwise the tenant's
// default pool (the first entry of its AllowedVolumePools, decision D1 in
// docs/volume-pools/architecture.md); with neither set, creation is
// refused -- fail-closed, matching
// quota.Entitlements.AllowsVolumePool's own posture.
//
// A failure after the reservation succeeds releases it (best-effort,
// logged on its own failure) UNLESS the registration failure is
// ErrTenantAlreadyExists: that means another create for the SAME id won
// the race and may still be using this exact reservation, so releasing it
// here would pull the pool out from under that create instead.
func (s *TenantService) reserveAndRegisterVolumeTenant(ctx context.Context, id string, cfg createTenantConfig) (string, error) {
	if s.volumeAllocator == nil {
		return "", seal.ErrPoolNotConfigured
	}
	ents, err := s.effectiveEntitlements(ctx, id)
	if err != nil {
		return "", err
	}
	poolName := cfg.volumePool
	if poolName == "" {
		var ok bool
		poolName, ok = ents.DefaultVolumePool()
		if !ok {
			return "", &quota.EntitlementError{TenantID: id, Feature: "volume_pool:<none>"}
		}
	}
	if !ents.AllowsVolumePool(poolName) {
		return "", &quota.EntitlementError{TenantID: id, Feature: "volume_pool:" + poolName}
	}

	var reserveBytes int64
	if s.defaultQuotas != nil {
		reserveBytes = s.defaultQuotas.MaxStorageBytes
	}
	if _, err := s.volumeAllocator.Reserve(ctx, id, poolName, volumePlacementPath(id), reserveBytes); err != nil {
		return "", &VolumePoolReserveError{TenantID: id, Pool: poolName, Err: err}
	}

	_, _, regErr := s.registry.RegisterVolumeTenant(ctx, id, cfg.barrierAutoUnseal)
	if regErr != nil {
		if !errors.Is(regErr, seal.ErrTenantAlreadyExists) {
			s.releaseVolumeReservation(ctx, id, poolName, "register")
		}
		return "", s.volumeRegisterError(ctx, id, "register-volume", regErr)
	}

	if cfg.barrierAutoUnseal {
		if initErr := s.registry.InitializeTenant(ctx, id, seal.Credentials{}); initErr != nil {
			_ = s.registry.UnregisterTenant(id)
			s.releaseVolumeReservation(ctx, id, poolName, "initialize")
			return "", &BarrierError{TenantID: id, Op: "initialize", Err: initErr}
		}
	}
	return poolName, nil
}

// volumePlacementPath is the pool-relative directory a volume-backed tenant's
// data lives in: its id. CreateTenant reserves it, and a reconcile that runs
// after the catalog Assignment was released derives it again from the
// tombstone's VolumePool, so every node can still find its own directory.
func volumePlacementPath(id string) string { return id }

// releaseVolumeReservation releases id's volume-pool reservation after a
// failed registration step, logging rather than returning a release
// failure: the caller is already reporting the original failure, and an
// orphaned reservation here is cleaned up by the next DestroyTenant or
// detected by capacity accounting, not a reason to mask the real error.
func (s *TenantService) releaseVolumeReservation(ctx context.Context, id, poolName, step string) {
	if err := s.volumeAllocator.Release(ctx, id); err != nil && s.logger != nil {
		s.logger.Warn("tenant create failed after reserving volume pool capacity; release also failed",
			slog.String("tenant_id", id), slog.String("pool", poolName), slog.String("step", step), slog.Any("error", err))
	}
}

// rollbackRegistration undoes the barrier this create provisioned when its
// metadata commit did not land. A prefix tenant provisioned nothing.
//
// What "undo" means depends on why the commit failed, and getting it wrong in
// either direction is a defect:
//
//   - The id was RETIRED under this create (*TenantDeletedError). Everything
//     provisioned for it is destroyed, durable records included: the boot path
//     restores a volume or raft tenant's barrier from its tenant-root record,
//     so merely unregistering would bring a retired id's barrier back on every
//     restart. Destroying is safe because a retired id has no rightful owner.
//   - The id was UNDONE and not yet released (*TenantUndoPendingError). The
//     same destruction is safe only while that tombstone still fences the id:
//     once it is released, a later create may hold the records, which are
//     keyed by id alone. fenceTeardown decides, and keeps the fence up for
//     the destruction by withholding this node's acknowledgement and voiding
//     every one already given; this node then reconciles the id, which
//     acknowledges it anew. Without the fence it only forgets the in-memory
//     registration, as below.
//   - Any other failure -- another create won the id, or the outcome is
//     unknown -- only forgets the in-memory registration. The durable records
//     may now belong to the create that won, and destroying them would take
//     that tenant's barrier with them.
func (s *TenantService) rollbackRegistration(ctx context.Context, id string, isolationType IsolationType, cause error) {
	s.rollbackHeld(ctx, id, isolationType, cause, s.undoAckHolds.hold(id))
}

// rollbackHeld is rollbackRegistration under a hold of the id's
// acknowledgement the caller already took, which it releases in every branch:
// after the fence when that leaves the records alone, after the destroy
// otherwise. An acknowledgement withheld from a pass while the hold was in
// place is re-run once it is released.
func (s *TenantService) rollbackHeld(ctx context.Context, id string, isolationType IsolationType, cause error, release func() bool) {
	if isolationType != IsolationBarrier && isolationType != IsolationVolume && isolationType != IsolationRaft {
		s.reconcileDeferred(ctx, id, release())
		return
	}
	var retired *TenantDeletedError
	var undone *TenantUndoPendingError
	if !errors.As(cause, &retired) && !errors.As(cause, &undone) {
		_ = s.registry.UnregisterTenant(id)
		s.reconcileDeferred(ctx, id, release())
		return
	}
	fenced, err := fenceTeardown(ctx, s.store, id)
	if err != nil {
		s.logger.Warn("tenant create lost to a delete; could not fence the id, barrier residue left to reconcile",
			slog.String("tenant_id", id),
			slog.String("error", err.Error()))
	}
	if !fenced {
		deferred := release()
		_ = s.registry.UnregisterTenant(id)
		s.reconcileDeferred(ctx, id, deferred)
		return
	}
	if err := s.registry.DestroyTenant(ctx, id); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
		s.logger.Warn("tenant create lost to a delete; retired id's barrier residue not fully destroyed",
			slog.String("tenant_id", id),
			slog.String("error", err.Error()))
	}
	if deferred := release(); undone != nil || deferred {
		if err := s.ReconcileUndone(ctx, id); err != nil {
			s.logger.Warn("tenant create lost to an undo; this node's acknowledgement left to reconcile",
				slog.String("tenant_id", id),
				slog.String("error", err.Error()))
		}
	}
}

// undoCommittedCreate undoes a create whose record committed but whose
// platform init statement could not be claimed, rather than leave a tenant no
// other node can serve. The record was visible from its commit, so a host
// reconcile (the in-process built-in role seeder) may already have committed
// roles and identity-index claims under the id. The undo is therefore
// UndoCreateTenant's fenced teardown, as for a first admin that could not be
// bound: the undone tombstone commits first, refusing every tombstone-guarded
// write after it, then the barrier, the keyspace and the identity claims are
// reclaimed, and the id is released for the create to be retried only once
// every node has acknowledged that cleanup (while the tenant-undo feature is
// not active, the id is retired as DeleteTenant retires it). It runs on a
// context detached from the caller's deadline, as bindFirstAdmin's undo does.
//
// A teardown refused before its fence committed leaves the tenant intact; the
// create is then undone as before the fence existed (barrier destroyed,
// record removed with no tombstone) rather than left half-provisioned. Each
// failure is logged: the caller reports cause.
func (s *TenantService) undoCommittedCreate(ctx context.Context, id string, cause error) {
	undoCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), firstAdminUndoTimeout)
	defer cancel()
	undoErr := s.UndoCreateTenant(undoCtx, id)
	if undoErr == nil {
		s.logger.Warn("tenant create undone: its platform init statement could not be claimed",
			slog.String("tenant_id", id), slog.Any("cause", cause))
		return
	}
	if _, tombstoned, err := s.deletedAt(undoCtx, id); err != nil || tombstoned {
		// The fence committed (or cannot be read): the id is retired or
		// undone, and a re-issued delete resumes the teardown.
		s.logger.Error("tenant create undone after its init statement failed; teardown left to a re-issued delete",
			slog.String("tenant_id", id), slog.Any("cause", cause), slog.Any("error", undoErr))
		return
	}
	s.logger.Error("tenant create undo refused before its fence; removing the record unfenced",
		slog.String("tenant_id", id), slog.Any("cause", cause), slog.Any("error", undoErr))
	if err := s.registry.DestroyTenant(undoCtx, id); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
		s.logger.Warn("tenant create undone after its init statement failed; barrier residue not fully destroyed",
			slog.String("tenant_id", id), slog.Any("cause", cause), slog.Any("error", err))
	}
	if err := s.store.Delete(undoCtx, metadataPrefix+id); err != nil {
		s.logger.Warn("tenant create undone after its init statement failed; record not removed",
			slog.String("tenant_id", id), slog.Any("cause", cause), slog.Any("error", err))
	}
}

// registerDedicatedBarrier registers an IsolationBarrier tenant's per-tenant
// barrier in the chosen key-management mode, on the volume layout and with
// its posture persisted, so the boot restore re-attaches it
// (seal.BarrierRegistry.RegisterBarrierTenant). For a system-managed
// (auto-unseal) tenant the DEK is wrapped under the system barrier and the
// barrier is initialized immediately so it is unsealed and ready and
// re-attaches credential-free at boot. For a self-managed tenant the barrier is registered
// SEALED and left uninitialized; the tenant admin drives Initialize/Unseal via
// the TenantBarrier* endpoints. Registration is rolled back on a failed init so
// no dangling, uninitialized barrier is left behind.
func (s *TenantService) registerDedicatedBarrier(ctx context.Context, id string, autoUnseal bool) (string, error) {
	if _, regErr := s.registry.RegisterBarrierTenant(ctx, id, autoUnseal); regErr != nil {
		if errors.Is(regErr, seal.ErrTenantAlreadyExists) {
			return "", ErrTenantAlreadyExists
		}
		return "", &BarrierError{TenantID: id, Op: "register", Err: regErr}
	}
	pool, err := s.barrierPlacementPool(ctx, id)
	if err != nil {
		_ = s.registry.UnregisterTenant(id)
		return "", &BarrierError{TenantID: id, Op: "placement", Err: err}
	}
	if !autoUnseal {
		// Self-managed: leave the barrier sealed for the tenant admin.
		return pool, nil
	}
	if initErr := s.registry.InitializeTenant(ctx, id, seal.Credentials{}); initErr != nil {
		_ = s.registry.UnregisterTenant(id)
		return "", &BarrierError{TenantID: id, Op: "initialize", Err: initErr}
	}
	return pool, nil
}

// barrierPlacementPool returns the pool the catalog placed a just-registered
// barrier tenant on. The tenant record carries it, and its tombstone after it,
// so a node that missed the undo or delete can still find its directory once
// the catalog Assignment is released (dataRootCandidates).
func (s *TenantService) barrierPlacementPool(ctx context.Context, id string) (string, error) {
	allocator := s.registry.VolumeAllocator()
	if allocator == nil {
		return "", seal.ErrPoolNotConfigured
	}
	assignment, err := allocator.Resolve(ctx, id)
	if err != nil {
		return "", err
	}
	return assignment.Pool, nil
}

// requireBarrierPool refuses an isolation change of tenant id to barrier
// unless this node could register the tenant's barrier, judged writing
// nothing by seal.AdmitRegistration: a node with no
// registry, no local pool, or none of whose pools resolves answers
// seal.ErrPoolNotConfigured (the last as *seal.PoolsUnresolvedError, which
// keeps each pool's own failure), a node with no per-tenant Pebble registry
// seal.ErrPerTenantRegistryNotConfigured, and a placement the registration
// would refuse its own error (go-qrdb#2108).
func (s *TenantService) requireBarrierPool(ctx context.Context, id string) error {
	if s.registry == nil {
		return seal.ErrPoolNotConfigured
	}
	if err := seal.AdmitRegistration(ctx, s.registry, id); err != nil {
		return fmt.Errorf("tenant: barrier pool for %s: %w", id, err)
	}
	return nil
}

// UpdateTenant applies a partial update to an existing tenant. Non-empty
// patch fields replace the corresponding stored value. When
// patch.IsolationType differs from the current value, the caller is expected
// to have already verified that the tenant has no data (the REST handler
// enforces this gate and returns 409 Conflict when data exists).
//
// A change to IsolationBarrier from another isolation type, on a node whose
// barrier registry could not place the tenant's barrier, is refused with
// seal.ErrPoolNotConfigured or the selected pool's own error, nothing
// written: CreateTenant refuses a barrier tenant there for the same reason
// (go-qrdb#2108). A patch that keeps barrier is not a change and is not
// checked.
func (s *TenantService) UpdateTenant(ctx context.Context, tenantID string, patch TenantPatch) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}

	if err := validateDescriptive(patch); err != nil {
		return nil, err
	}
	if err := validateRegistrationMode(tenantID, patch.RegistrationMode); err != nil {
		return nil, err
	}

	swapper, _ := s.store.(tenantRecordSwapper)
	info, err := updateTenantRecord(ctx, s, swapper, tenantID, patch)
	if err != nil {
		return nil, err
	}

	s.logger.Info("tenant updated",
		slog.String("tenant_id", tenantID))

	return info, nil
}

// GetTenant retrieves tenant metadata by ID from the storage backend.
func (s *TenantService) GetTenant(ctx context.Context, tenantID string) (*TenantInfo, error) {
	_, info, err := s.GetTenantRecord(ctx, tenantID)
	return info, err
}

// GetTenantRecord is GetTenant that also returns the stored bytes of the
// tenant's record (the shared-store value under MetadataKey) that the
// returned info was decoded from and its local-resolution check judged. A
// caller that guards later writes on the record not changing guards on these
// bytes, so the record it writes under is exactly the one this lookup
// checked, never a replacement committed after it.
func (s *TenantService) GetTenantRecord(ctx context.Context, tenantID string) ([]byte, *TenantInfo, error) {
	if tenantID == "" {
		return nil, nil, ErrEmptyTenantID
	}
	data, info, err := s.readTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, nil, err
	}

	// A single Get must show the same refusal ListTenants already does:
	// one tenant this node cannot resolve is reported, not silently
	// returned as if it were served.
	if rerr := s.checkLocalResolution(ctx, info); rerr != nil {
		info.Refusal = rerr
		s.logger.Error("tenant refused on this node; its data is not opened",
			slog.String("tenant_id", info.ID),
			slog.Any("error", rerr))
	}

	return data, info, nil
}

// readTenantRecord returns the stored bytes of tenantID's record and their
// decoding, without GetTenant's local-resolution check: the bytes are what
// UpdateTenant commits against. See tenantRecordUpdater.
func (s *TenantService) readTenantRecord(ctx context.Context, tenantID string) ([]byte, *TenantInfo, error) {
	data, err := s.store.Get(ctx, metadataPrefix+tenantID)
	if err != nil {
		if errors.Is(err, seal.ErrSecretNotFound) {
			return nil, nil, ErrTenantNotFound
		}
		return nil, nil, newStoreError("get", err)
	}
	var info TenantInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, nil, &StoreError{Op: "unmarshal", Err: err}
	}
	return data, &info, nil
}

// checkTenantUpdate runs UpdateTenant's admission and isolation checks of
// patch against info. See tenantRecordUpdater.
func (s *TenantService) checkTenantUpdate(ctx context.Context, info *TenantInfo, patch TenantPatch) error {
	if patch.IsolationType != "" && patch.IsolationType != info.EffectiveIsolationType() {
		if err := s.admitIsolated(patch.IsolationType); err != nil {
			return err
		}
		if patch.IsolationType == IsolationBarrier {
			if err := s.requireBarrierPool(ctx, info.ID); err != nil {
				return err
			}
		}
	}
	if err := s.checkIsolationChange(ctx, info, patch); err != nil {
		return err
	}
	return checkIsolationPolicyChangeFor(info, patch)
}

// swapRecord commits mutate against tenantID's record. See swapTenantRecord.
func (s *TenantService) swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error) {
	swapper, _ := s.store.(tenantRecordSwapper)
	return swapTenantRecord(ctx, s, swapper, tenantID, mutate)
}

// MigrateMetadata copies tenant metadata records from src into dst for any
// tenant ID not already present in dst. It is a one-time, idempotent
// compatibility shim for deployments whose TenantInfo records were persisted
// to a node-local seal store before tenant metadata moved onto the replicated
// system shard (see the tenant-store wiring in the lifecycle package). Records
// already present in dst are left untouched. Per-record destination errors are
// logged and skipped so a transient backend issue (e.g. no elected leader yet)
// never aborts boot — the next boot retries because the record is still absent
// from dst. It returns the number of records copied into dst.
//
// On a freshly initialized cluster src holds no tenant metadata and this is a
// no-op.
func MigrateMetadata(ctx context.Context, src, dst seal.StorageBackend, logger *slog.Logger) (int, error) {
	if src == nil || dst == nil {
		return 0, ErrNilStore
	}
	if logger == nil {
		logger = slog.Default()
	}

	keys, err := src.List(ctx, metadataPrefix)
	if err != nil {
		return 0, &StoreError{Op: "migrate-list", Err: err}
	}

	migrated := 0
	for _, key := range keys {
		data, err := src.Get(ctx, key)
		if err != nil {
			if errors.Is(err, seal.ErrSecretNotFound) {
				continue
			}
			logger.Warn("tenant metadata migration: source record unreadable; skipping",
				slog.String("key", key), slog.String("error", err.Error()))
			continue
		}

		// Skip records already present in the destination.
		if _, derr := dst.Get(ctx, key); derr == nil {
			continue
		} else if !errors.Is(derr, seal.ErrSecretNotFound) {
			logger.Warn("tenant metadata migration: destination read failed; skipping",
				slog.String("key", key), slog.String("error", derr.Error()))
			continue
		}

		if perr := dst.Put(ctx, key, data); perr != nil {
			logger.Warn("tenant metadata migration: destination write failed; skipping",
				slog.String("key", key), slog.String("error", perr.Error()))
			continue
		}

		migrated++
		logger.Info("tenant metadata migrated to replicated store",
			slog.String("key", key))
	}

	return migrated, nil
}

// ListTenants returns metadata for all registered tenants by scanning
// the metadata prefix in the storage backend.
func (s *TenantService) ListTenants(ctx context.Context) ([]TenantInfo, error) {
	keys, err := s.store.List(ctx, metadataPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list", Err: err}
	}

	tenants := make([]TenantInfo, 0, len(keys))
	for _, key := range keys {
		data, err := s.store.Get(ctx, key)
		if err != nil {
			// Skip entries that disappeared between list and get.
			if errors.Is(err, seal.ErrSecretNotFound) {
				continue
			}
			return nil, newStoreError("get", err)
		}

		var info TenantInfo
		if err := json.Unmarshal(data, &info); err != nil {
			s.logger.Warn("skipping corrupt tenant metadata",
				slog.String("key", key),
				slog.String("error", err.Error()))
			continue
		}
		// One tenant this node cannot resolve must not take the others down
		// with it: it is listed, refused, and its data is never opened.
		if rerr := s.checkLocalResolution(ctx, &info); rerr != nil {
			info.Refusal = rerr
			s.logger.Error("tenant refused on this node; its data is not opened",
				slog.String("tenant_id", info.ID),
				slog.Any("error", rerr))
		}
		tenants = append(tenants, info)
	}

	return tenants, nil
}

// checkLocalResolution reports whether info's dedicated-isolation directory
// resolves on this node, without storing the resolved path: ListTenants
// calls this to populate TenantInfo.Refusal, since a volume pool that
// failed to open or a missing catalog Assignment must refuse only this one
// tenant rather than fail the whole listing. A no-op for prefix/barrier
// tenants, which have no dedicated directory to resolve.
func (s *TenantService) checkLocalResolution(ctx context.Context, info *TenantInfo) error {
	if info.IsolationType != IsolationVolume && info.IsolationType != IsolationRaft {
		return nil
	}
	if _, err := s.registry.LocalTenantDataRoot(ctx, info.ID); err != nil {
		return &BarrierError{TenantID: info.ID, Op: "resolve-data-root", Err: err}
	}
	return nil
}

// DeleteTenant retires a tenant id and reclaims what the tenant owned.
//
// The order is the whole design, and every step is placed by one rule:
// PERSIST THE RETIREMENT BEFORE ANYTHING IRREVERSIBLE (go-qrdb#483).
//
//  0. REFUSE a RESERVED id outright, before any read. The reserved set --
//     "system", "default", "_*", "*:*" -- is declared once, in
//     reservedTenantIDReason, and consulted by creation and deletion alike.
//     The reclamation in step 5 already refused the system tenant, but that
//     guards the last step and step 4 is irreversible, so the same judgement
//     is hoisted to the front.
//  1. REFUSE while the tenant still owns databases. Teardown is bottom-up: a
//     database's own drop reclaims the keyspace that database owns
//     (go-qrdb#412), so by the time this runs, what is left under the tenant
//     is its identity records and its DEK keyring. That is what keeps step 5
//     bounded.
//  2. WRITE THE TOMBSTONE. From here the id is retired permanently: no
//     tenant may ever be created under it again, so no later principal can
//     inherit whatever the later steps have not yet removed.
//  3. DELETE THE METADATA. Steps 2 and 3 together are the FENCE, and they are
//     in this order so a crash between them leaves an id that is retired and
//     a record that still describes it -- never the reverse. Once both have
//     committed the tenant no longer resolves: GetTenant reports not-found,
//     ListTenants omits it, and StoreResolver refuses the id outright rather
//     than serving it as an unregistered prefix tenant. That refusal is also
//     what makes the tenant's DEK keyring unusable from this point on: the
//     keyring is a record in the store the resolver no longer hands out.
//     Neither step destroys anything, so a failure in either aborts with the
//     tenant INTACT.
//  4. STOP WHAT RUNS UNDER THE BARRIER, then UNREGISTER AND DESTROY IT,
//     including the durable records behind it. An isolated tenant's home group
//     is retired from the placement table and this node's runtimes for the
//     tenant are closed first, so no replica writes through a sealed
//     barrier. Retiring the home group is the first irreversible step --
//     every node removes its replica -- and it is safe because the fence
//     already made the tenant unresolvable. A dedicated-isolation
//     tenant's data and keyring are encrypted under that barrier. Leaving
//     the records behind is not a leak but a defect: the boot path restores
//     a per-tenant barrier from them, so a deleted tenant's barrier would
//     come back on the next restart.
//  5. RECLAIM THE KEYSPACE, synchronously, which removes the keyring record
//     with the rest of the tenant's records.
//
// # Why the fence is first
//
// The DEK used to be shredded first, and that was the defect go-qrdb#483
// reports: a transient failure of the tombstone write returned an error that
// reads as "nothing changed" while leaving a LIVE, resolvable, listed tenant
// whose every byte was already permanently undecryptable.
//
// Fencing first strands no key that is readable -- steps 2 and 3 make the
// tenant unresolvable before step 4 can destroy anything -- and it strands no
// metadata for a keyless tenant, because the metadata is gone before any key
// is. What it can leave is a retired id whose barrier or keyspace still
// exists: residue reachable by nobody, removed by re-issuing the call.
//
// # Resuming
//
// Every step after the fence is idempotent -- DestroyTenant treats an
// unregistered tenant as success, and the reclaimer treats an empty keyspace
// as success -- so re-issuing DeleteTenant over a partly finished teardown
// completes it rather than wedging. A failure on the far side of the fence is
// reported as *TeardownError, which says so.
//
// Step 5 is synchronous rather than a background sweep because step 1 has
// already bounded it. What remains under a tenant whose databases are gone
// is its identity records -- users, roles, permission scopes, invitations --
// which the quota plane limits by MaxUsers and MaxRoles, plus one keyring
// record. That is strictly less work than DROP DATABASE already performs
// synchronously on the same key-at-a-time path.
func (s *TenantService) DeleteTenant(ctx context.Context, tenantID string) error {
	return s.deleteTenant(ctx, tenantID, newTombstone, nil)
}

// deleteTenant is DeleteTenant with the tombstone its fence writes built by
// mint: newTombstone for a deletion, newUndoneTombstone for an undone create
// (see UndoCreateTenant). Every other step is the same for both.
//
// selected is the tenant record a caller chose this teardown by, or nil to
// tear down whichever is stored. When the stored record is another by now, or
// gone, the teardown returns errTenantRecordChanged and has written nothing;
// see retire.
func (s *TenantService) deleteTenant(ctx context.Context, tenantID string, mint tombstoneMinter, selected []byte) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	// 0. A reserved id is not deletable, and this runs before step 1 rather
	//    than beside step 5 so it prevents the COMMITS, not just the
	//    destructive read. See validateDeletableTenantID.
	if err := validateDeletableTenantID(tenantID); err != nil {
		return err
	}
	// This node withholds its acknowledgement of the id's undo until the
	// whole teardown, however it overlaps another, is over; see
	// holdTeardown.
	defer holdTeardown(ctx, &s.undoAckHolds, s, s.logger, tenantID)()

	// Read the tenant BEFORE anything is destroyed: the tombstone records
	// what the tenant was, and the reclamation needs to know where it lived.
	record, info, err := s.GetTenantRecord(ctx, tenantID)
	if selected != nil && (errors.Is(err, ErrTenantNotFound) || err == nil && !bytes.Equal(record, selected)) {
		return errTenantRecordChanged
	}
	if err != nil {
		if errors.Is(err, ErrTenantNotFound) {
			// A tenant whose metadata is already gone but whose id is
			// tombstoned is a teardown interrupted on the far side of the
			// fence. Resume it from step 4 rather than reporting not-found,
			// so a teardown that failed once can be completed by re-issuing
			// the same call. Steps 1 to 3 are already done, and steps 4 and 5
			// are exactly the steps whose failure leaves this state.
			if _, tombstoned, tErr := s.deletedAt(ctx, tenantID); tErr == nil && tombstoned {
				return s.finishTeardown(ctx, tenantID)
			}
		}
		return err
	}

	// A tenant still being filled under a provision fence is left as it is:
	// checked on the record just read and before the first write.
	if err := refuseFencedCleanup(ctx, s.store.Get, tenantID); err != nil {
		return err
	}

	// The tombstone the fence writes; an undone create's decides the
	// bottom-up refusal below too.
	tomb := mint(info, time.Now().UTC())

	// 1. Bottom-up refusal.
	if err := s.refuseIfDatabasesRemain(ctx, tenantID); err != nil && !undoWithoutHome(s.logger, info, tomb, err) {
		return err
	}
	// The refusal of a tenant whose volume move is running, and 2 and 3, the
	// fence. Nothing here destroys anything, so a failure leaves the tenant
	// intact and the error says only that.
	movesFenced, err := s.retire(ctx, tenantID, selected, tomb)
	if err != nil {
		return err
	}

	s.logger.Info("tenant retired",
		slog.String("tenant_id", tenantID),
		slog.String("isolation_type", string(info.EffectiveIsolationType())))

	// 4 and 5.
	return s.destroyRetired(ctx, tenantID, movesFenced)
}

// retire refuses a tenant whose volume move is running (decision Q10) and
// then runs deleteTenant's steps 2 and 3. It reports whether the tenant's
// moves are fenced already; if not, destroyRetired fences them. The tombstone
// carries the deletion record, counted while the tenant's own store still
// exists.
//
// A teardown of whichever record is stored fences the moves first. The
// refusal is a conditional transition in the replicated volume catalog, not a
// read: fenceMoves marks the assignment retiring in the same transaction that
// proves no journal exists, and AdmitMove refuses a retiring assignment, so a
// move cannot be admitted between this check and the teardown. The mark is
// never lifted: a delete that fails later is re-issued, and moves stay
// refused meanwhile.
//
// A teardown of a selected record may still find that the record is another
// by now, and that tenant keeps its volume moves. So the moves are only read
// here, and fenced once retireSelected committed. A move admitted between the
// two stops the teardown before anything is destroyed.
func (s *TenantService) retire(ctx context.Context, tenantID string, selected []byte, tomb *Tombstone) (movesFenced bool, err error) {
	batch := provisionBatcherOf(s.store)
	if selected == nil || batch == nil {
		// A store without a guarded batch keeps this order for a selected
		// record too: deleteTenant's read alone compared the record, so a
		// create that ends after that read is still torn down.
		if err := s.fenceMoves(ctx, tenantID); err != nil {
			return false, err
		}
		ts, err := s.stampDeletion(ctx, tenantID, tomb)
		if err != nil {
			return true, err
		}
		return true, s.fence(ctx, tenantID, ts)
	}
	if err := s.refuseRunningMove(ctx, tenantID); err != nil {
		return false, err
	}
	ts, err := s.stampDeletion(ctx, tenantID, tomb)
	if err != nil {
		return false, err
	}
	return false, retireSelected(ctx, batch, s.store.Get, tenantID, selected, ts)
}

// moveReader is the part of the volume catalog retire reads a running move
// from. The catalog (*volume.Catalog) implements it.
type moveReader interface {
	GetMove(ctx context.Context, tenantID string) (*volume.Move, error)
}

// refuseRunningMove returns *volume.MoveConflictError while a move of
// tenantID is journalled. It writes nothing. A journal that cannot be read
// refuses too.
func (s *TenantService) refuseRunningMove(ctx context.Context, tenantID string) error {
	moves, ok := s.volumeAllocator.(moveReader)
	if !ok {
		return nil
	}
	_, err := moves.GetMove(ctx, tenantID)
	var none *volume.MoveNotFoundError
	if errors.As(err, &none) {
		return nil
	}
	if err != nil {
		return err
	}
	return &volume.MoveConflictError{TenantID: tenantID, Reason: "tenant delete is refused while a move runs"}
}

// moveFencer is the part of the volume catalog deleteTenant fences moves
// with. The catalog (*volume.Catalog) implements it; an allocator that does
// not has no move journal, so no tenant of it can be moving.
type moveFencer interface {
	FenceForDelete(ctx context.Context, tenantID string) error
}

// fenceMoves marks tenantID's assignment retiring so no move is admitted
// over its teardown; a running move refuses it with *volume.MoveConflictError
// before any tombstone is written. A store failure fails closed: the delete
// is refused rather than tearing down data a move may own.
func (s *TenantService) fenceMoves(ctx context.Context, tenantID string) error {
	fencer, ok := s.volumeAllocator.(moveFencer)
	if !ok || fencer == nil {
		return nil
	}
	return fencer.FenceForDelete(ctx, tenantID)
}

// fence runs DeleteTenant's steps 2 and 3: retire the id, then remove the
// metadata record that makes it resolvable.
//
// It is the whole of the reversible half of a deletion. Neither write
// destroys anything a later call could not reproduce, so a failure returns
// with the tenant exactly as it was -- which is what lets the errors it
// returns say "nothing changed" truthfully.
//
// A retirement that carries a deletion record is written once, with a
// conditional write (see putDeletionTombstone): over no tombstone or an
// undone one it is put, and over a retirement that already carries a
// record it is not written at all. A re-issued or overlapping delete that
// reaches here therefore keeps the first pass's record, its DeletedAt,
// deletion id, actor and counts, so every pass completes, and audits, the
// one deletion. A store without the conditional writes is refused. An undone
// tombstone is also a conditional write that never replaces a retirement;
// see putTombstone.
// The id is taken as its own argument rather than read off info, because the
// key the fence writes must be the one the caller asked about even when the
// record it decoded disagrees.
func (s *TenantService) fence(ctx context.Context, tenantID string, ts *Tombstone) error {
	if err := putTombstone(ctx, s.store, tenantID, ts); err != nil {
		return err
	}
	if err := s.store.Delete(ctx, metadataPrefix+tenantID); err != nil {
		return &StoreError{Op: "delete", Err: err}
	}
	return nil
}

// finishTeardown runs DeleteTenant's last two steps: destroy the barrier
// and every durable record that would restore it, then reclaim the keyspace.
//
// They are one function because they are what a re-issued delete resumes.
// Both run after the fence has committed, so by the time either can fail the
// id is already retired and the tenant no longer resolves; both are
// idempotent, so running them again over a partly-finished teardown
// completes it. Every failure is wrapped in *TeardownError, which is what
// tells the operator the tenant is gone from the system's view even though
// this call failed.
func (s *TenantService) finishTeardown(ctx context.Context, tenantID string) error {
	return s.destroyRetired(ctx, tenantID, false)
}

// destroyRetired is finishTeardown for a caller that knows whether the
// tenant's volume moves are fenced already.
func (s *TenantService) destroyRetired(ctx context.Context, tenantID string, movesFenced bool) error {
	// Under deleteTenant's hold: void every acknowledgement given before it,
	// and destroy nothing once the id was released. See guardTeardown.
	if destroy, err := guardTeardown(ctx, s.store, s.logger, tenantID); !destroy {
		return err
	}

	// The move fence of a teardown that retired its tenant first (see
	// retire), after the guard: a released id's assignment is the next
	// tenant's. A move that runs still owns the data and the barrier, so
	// nothing is destroyed before it ends.
	if !movesFenced {
		if err := s.fenceMoves(ctx, tenantID); err != nil {
			return &TeardownError{TenantID: tenantID, Err: err}
		}
	}

	// 3a. Revoke the tenant's credentials (go-qrdb#1788) before anything is
	//     destroyed or released: drop what the auth chain caches about the
	//     tenant so its sessions and bearers are refused at once, not after
	//     a cache TTL. Fail closed; a re-issued delete runs it again.
	if err := s.revokeCredentials(ctx, tenantID); err != nil {
		return err
	}

	// 4a. Stop what still runs under the barrier before destroying it. A
	//     isolated tenant's home group outlives the fence -- it is a placement,
	//     not a database the bottom-up refusal saw dropped -- and a replica
	//     still writing when its barrier seals takes the node down. The
	//     placement goes first so no node starts the replica again; then this
	//     node's own runtimes are closed. Other nodes close theirs on the
	//     placement delete, and the deleted-tenant reconcile closes them
	//     before it releases their barrier.
	if s.homes != nil {
		if err := s.homes.RetireTenantHome(ctx, tenantID); err != nil {
			return &TeardownError{TenantID: tenantID, Err: &RuntimeStopError{TenantID: tenantID, Op: "retire-home", Err: err}}
		}
	}
	if closer := s.TenantRuntimeCloser(); closer != nil {
		if err := closer.CloseTenantRuntime(ctx, tenantID); err != nil {
			return &TeardownError{TenantID: tenantID, Err: &RuntimeStopError{TenantID: tenantID, Op: "close-runtime", Err: err}}
		}
	}

	// 4b. Not-found is success: the registry may never have held this tenant
	//    (registration failed, or this is a node that never attached it), and
	//    the delete must stay re-issuable.
	//    Destroyed, and the provider record cleared, under the init lock a
	//    watcher's self-init holds from recording its answer to registering
	//    the barrier: the record is deleted above, so a self-init after this
	//    finds the tenant gone and registers nothing.
	unlockInit := s.lockInit(tenantID)
	s.keyAttempts.forget(tenantID)
	if err := s.registry.DestroyTenant(ctx, tenantID); err != nil {
		if !errors.Is(err, seal.ErrTenantNotFound) {
			unlockInit()
			return &TeardownError{TenantID: tenantID, Err: &BarrierError{TenantID: tenantID, Op: "destroy", Err: err}}
		}
	}
	unlockInit()

	// Clean up any active tenant ceremony service (destroys pending share
	// enclaves and releases challenge state).
	s.tenantCeremonies.Delete(tenantID)

	// 5. Reclaim the keyspace.
	if err := s.reclaim(ctx, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}

	// 5a. Release the tenant's identity-index claims. The index lives in
	//     the system namespace, outside the prefix step 5 reclaims, and a
	//     claim left behind keeps routing a by-id read of the deleted
	//     tenant's users and roles (go-qrdb#1783).
	if err := s.releaseIdentities(ctx, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}

	// 6. An undone id's teardown is complete. Nothing acknowledges the
	//    undo before this commits.
	if err := markTornDown(ctx, s.store, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}

	// 7. Last: the tenant_deleted event, from the tombstone's deletion
	//    record, once; an undone create has no record.
	if err := s.auditDeleted(ctx, s.store, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}
	s.logger.Info("tenant deleted", slog.String("tenant_id", tenantID))
	return nil
}

// refuseIfDatabasesRemain returns *TenantHasDatabasesError when the tenant
// still owns databases.
//
// With no DatabaseLister wired the check cannot be evaluated and the deletion
// proceeds; see WithDatabaseLister for why that is not a fail-open. An
// enumeration that FAILS is a different matter and aborts the deletion:
// "I could not find out" is not the same answer as "none".
func (s *TenantService) refuseIfDatabasesRemain(ctx context.Context, tenantID string) error {
	if s.databases == nil {
		return nil
	}
	names, err := s.databases.TenantDatabases(ctx, tenantID)
	if err != nil {
		return &DatabaseListError{TenantID: tenantID, Err: err}
	}
	if len(names) == 0 {
		return nil
	}
	return &TenantHasDatabasesError{TenantID: tenantID, Databases: names}
}

// reclaim runs the configured KeyspaceReclaimer over the tenant, wrapping a
// failure so the caller can tell a reclamation failure (id already retired,
// re-issue to resume) from a refusal (nothing changed).
func (s *TenantService) reclaim(ctx context.Context, tenantID string) error {
	if s.reclaimer == nil {
		return nil
	}
	if err := s.reclaimer.ReclaimTenantKeyspace(ctx, tenantID); err != nil {
		return &KeyspaceReclaimError{TenantID: tenantID, Err: err}
	}
	return nil
}

// UpdateQuotas updates the resource quotas for a tenant and persists
// the change to the metadata store. The tenant must exist.
func (s *TenantService) UpdateQuotas(ctx context.Context, tenantID string, quotas *quota.Quotas) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if quotas == nil {
		return nil, ErrNilQuotas
	}

	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	// Security review finding 6: a volume/raft tenant's catalog
	// reservation must equal its OWN MaxStorageBytes quota, not drift
	// from it the moment an operator changes the quota after creation.
	// Adjusted BEFORE the metadata write below, so a capacity refusal
	// (the new quota would not fit the pool) refuses the whole update
	// rather than recording a quota the catalog cannot back; a tenant
	// with no catalog Assignment at all (prefix/barrier isolation, or
	// pool-unavailable on this node) is a no-op, not an error.
	if s.volumeAllocator != nil {
		switch info.EffectiveIsolationType() {
		case IsolationVolume, IsolationRaft:
			if _, err := s.volumeAllocator.AdjustReservation(ctx, tenantID, quotas.MaxStorageBytes); err != nil {
				var notFound *volume.AssignmentNotFoundError
				if !errors.As(err, &notFound) {
					return nil, &VolumePoolReserveError{TenantID: tenantID, Pool: info.VolumePool, Err: err}
				}
			}
		}
	}

	info, err = s.swapRecord(ctx, tenantID, replaceQuotas(quotas))
	if err != nil {
		return nil, err
	}

	s.logger.Info("tenant quotas updated", slog.String("tenant_id", tenantID))

	return info, nil
}

// UpdateEntitlements updates the feature entitlements for a tenant and persists
// the change to the metadata store. The tenant must exist; a nil entitlements
// pointer returns ErrNilEntitlements.
func (s *TenantService) UpdateEntitlements(ctx context.Context, tenantID string, entitlements *quota.Entitlements) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if entitlements == nil {
		return nil, ErrNilEntitlements
	}

	info, err := s.swapRecord(ctx, tenantID, replaceEntitlements(entitlements))
	if err != nil {
		return nil, err
	}

	s.logger.Info("tenant entitlements updated", slog.String("tenant_id", tenantID))

	return info, nil
}

// Quotas returns the resource limits configured for the given tenant.
// When the tenant has no quotas configured, the operator-configured default
// quotas are returned, or a zero-value Quotas (all limits at system default)
// when no defaults are configured. Implements quota.QuotaProvider.
func (s *TenantService) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if info.Quotas != nil {
		return info.Quotas, nil
	}
	if s.defaultQuotas != nil {
		return s.defaultQuotas, nil
	}
	return &quota.Quotas{}, nil
}

// effectiveEntitlements returns the entitlements in force for the tenant: its
// own Entitlements when set, otherwise the operator-configured defaults, and
// finally the conservative built-in defaults (prefix-only) when neither is set.
func (s *TenantService) effectiveEntitlements(ctx context.Context, tenantID string) (*quota.Entitlements, error) {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		// A not-yet-provisioned tenant has the configured defaults. This lets
		// CreateTenant gate the requested isolation mode against the operator's
		// default entitlements before the metadata record exists, instead of
		// surfacing the lookup miss as an error.
		if errors.Is(err, ErrTenantNotFound) {
			if s.defaultEnts != nil {
				return s.defaultEnts, nil
			}
			return quota.DefaultEntitlements(), nil
		}
		return nil, err
	}
	if info.Entitlements != nil {
		return info.Entitlements, nil
	}
	if s.defaultEnts != nil {
		return s.defaultEnts, nil
	}
	return quota.DefaultEntitlements(), nil
}

// CheckIsolation returns nil if the tenant is entitled to the given isolation
// mode, or a *quota.EntitlementError otherwise. The system tenant is implicitly
// entitled to every mode. Implements quota.EntitlementChecker.
// ReplicatedAuditEnabled reports whether tenantID's events may be written to
// the cluster-wide replicated audit chain: its own
// Entitlements.AllowReplicatedAudit when its record sets one, otherwise the
// operator-configured default, finally quota.DefaultEntitlements's
// conservative false.
//
// Unlike CheckIsolation and CheckBarrierMode, the system tenant is NOT
// implicitly entitled here: the system tenant's own platform-event trail is
// not provisioned through this entitlements path at all, and is governed by
// a separate top-level setting (the daemon's audit platform-events switch)
// this method does not read. A caller resolving the system tenant's own
// posture must check that setting itself.
func (s *TenantService) ReplicatedAuditEnabled(ctx context.Context, tenantID string) (bool, error) {
	if tenantid.IsSystem(tenantID) {
		return false, nil
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return false, err
	}
	return ents.AllowReplicatedAudit, nil
}

func (s *TenantService) CheckIsolation(ctx context.Context, tenantID, mode string) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsIsolation(mode) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Mode: mode}
}

// CheckBarrierMode returns nil if the tenant may use the given barrier sealing
// strategy for its isolated barrier, or a *quota.EntitlementError otherwise. The
// system tenant is implicitly entitled to every mode. The shared system-barrier
// option (seal.StrategySystemBarrier) is gated by the tenant's SystemBarrierQuota
// (0 ⇒ unavailable); every other (dedicated) mode is gated by AllowedBarrierModes.
// Implements the barrier-mode half of the tenant governance plane.
func (s *TenantService) CheckBarrierMode(ctx context.Context, tenantID string, mode seal.StrategyID) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	if mode == seal.StrategySystemBarrier {
		quotas, err := s.Quotas(ctx, tenantID)
		if err != nil {
			return err
		}
		if quotas.AllowsSystemBarrier() {
			return nil
		}
		return &quota.EntitlementError{TenantID: tenantID, Feature: "barrier_mode:" + string(mode)}
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsBarrierMode(string(mode)) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: "barrier_mode:" + string(mode)}
}

// CheckFeature returns nil if the tenant is entitled to the named feature, or a
// *quota.EntitlementError otherwise. The system tenant is implicitly entitled
// to every feature. Implements quota.EntitlementChecker.
func (s *TenantService) CheckFeature(ctx context.Context, tenantID, feature string) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsFeature(feature) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
}

// IncrementQuotaUsage increments the current-usage counter for the given
// resource by delta and persists the change. Returns QuotaExceededError
// when the resulting usage would exceed the configured limit. delta must
// be positive; a zero or negative delta returns an error.
func (s *TenantService) IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if delta <= 0 {
		return nil, &StoreError{Op: "increment-quota", Err: errors.New("delta must be positive")}
	}
	info, err := s.swapRecord(ctx, tenantID, incrementUsage(tenantID, resource, delta))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage incremented",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("delta", delta))
	return info, nil
}

// DecrementQuotaUsage decrements the current-usage counter for the given
// resource by delta. The counter is clamped to zero. delta must be
// positive; a zero or negative delta returns an error.
func (s *TenantService) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if delta <= 0 {
		return nil, &StoreError{Op: "decrement-quota", Err: errors.New("delta must be positive")}
	}
	info, err := s.swapRecord(ctx, tenantID, decrementUsage(resource, delta))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage decremented",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("delta", delta))
	return info, nil
}

// SetQuotaUsage overwrites the current-usage counter for the given resource to
// the supplied absolute value and persists the change. Unlike
// IncrementQuotaUsage it does NOT enforce the configured limit, so the true
// usage can be recorded even when it exceeds the limit (subsequent writes are
// then blocked by enforcement). It is used by the storage-quota reconciler to
// correct drift from the in-memory accumulator. Negative values are clamped to
// zero.
func (s *TenantService) SetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, value int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if value < 0 {
		value = 0
	}
	info, err := s.swapRecord(ctx, tenantID, setUsage(resource, value))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage set",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("value", value))
	return info, nil
}

// CountQuotaUsage raises the current-usage counter for the given resource to
// the number of objects count finds, when the counter is below it. It never
// lowers the counter, which may hold the reservation of a create in flight,
// and it does not enforce the limit. A metered create calls it before its
// reservation, so an object that predates the metering is counted.
func (s *TenantService) CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	return countUsage(ctx, s, tenantID, resource, count)
}

// GetQuotaUsage returns the current-usage value for the given resource
// and tenant without modifying any state.
func (s *TenantService) GetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error) {
	if tenantID == "" {
		return 0, ErrEmptyTenantID
	}
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	if info.Quotas == nil {
		return 0, nil
	}
	usage, err := info.Quotas.CurrentUsage(resource)
	if err != nil {
		return 0, &StoreError{Op: "get-quota-usage", Err: err}
	}
	return usage, nil
}

// enforceTenantScope verifies the caller's authenticated tenant binding
// permits a barrier operation against targetTenantID. A caller bound to the
// system tenant passes: cross-tenant administrative flows, daemon-internal
// maintenance, and embedded in-process hosts carry no tenant binding and
// resolve to the system tenant via FromContext. A caller bound to any other
// tenant may only target its own tenant.
//
// This is the service-layer tenant-isolation defense. Transport-level RBAC
// (AuthorizeTenant + the ScopeTenantOnly rule on tenant_barrier:*
// permissions) is the first gate, but in-process surfaces and any transport
// that fails to bind the true target tenant must still fail closed here.
func enforceTenantScope(ctx context.Context, targetTenantID, op string) error {
	caller := FromContext(ctx)
	if tenantid.IsSystem(caller) || caller == targetTenantID {
		return nil
	}
	return &TenantScopeError{
		CallerTenantID: caller,
		TargetTenantID: targetTenantID,
		Op:             op,
	}
}

// TenantBarrierInit initializes the per-tenant barrier using the default
// passphrase (software) seal strategy. It delegates to
// TenantBarrierInitWithStrategy with seal.StrategyPassphrase for
// backward compatibility with all existing callers.
//
// Authorization — who may call this — is enforced at the API/transport
// layer; tenant-scope containment is enforced here.
func (s *TenantService) TenantBarrierInit(ctx context.Context, tenantID string, passphrase []byte, threshold, shares int) (*TenantBarrierInitResult, error) {
	return s.TenantBarrierInitWithStrategy(ctx, tenantID, passphrase, threshold, shares, seal.StrategyPassphrase, nil)
}

// TenantBarrierShamirRoster carries the inline Shamir share-holder roster a
// tenant barrier initialization registers atomically with itself, through
// the same holder engine standalone officer registration uses -- mirroring
// how the system barrier's "qrdb init" takes its officer roster inline,
// because a dedicated tenant's own IAM is encrypted behind the very barrier
// its officers exist to help initialize, so no RBAC-backed registration
// could reach it beforehand. Ignored (nil is equivalent to empty) by every
// strategy but Shamir.
type TenantBarrierShamirRoster struct {
	// Officers is the roster to register, each validated (unique username,
	// valid role, a CSR that parses and verifies) before any of them is
	// registered. Its length must equal the requested share total.
	Officers []ceremony.OfficerConfig
	// Policy is the factor policy new holders enrol under ("" selects the
	// holder engine's default, "designated").
	Policy seal.FactorPolicy
}

// TenantBarrierInitWithStrategy initializes the per-tenant barrier using the
// explicitly requested seal strategy. When strategyID is empty it defaults to
// seal.StrategyPassphrase. The strategy that seals this node's key is resolved
// through the BarrierKeyProvider (WithBarrierKeyProvider), which is told the
// tenant's barrier, this node and the owner's KeyRef (WithBarrierKeyRef).
//
// The passphrase is required when the provider declares
// seal.CredentialPassphrase; for every other credential kind it is ignored. It is BORROWED for the
// duration of the call — copied into protected memory and left as it was for
// the caller to wipe. The tenant must exist.
//
// Authorization — who may call this — is enforced at the API/transport
// layer, not here.
func (s *TenantService) TenantBarrierInitWithStrategy(
	ctx context.Context,
	tenantID string,
	passphrase []byte,
	threshold, shares int,
	strategyID seal.StrategyID,
	roster *TenantBarrierShamirRoster,
	opts ...TenantBarrierInitOption,
) (*TenantBarrierInitResult, error) {
	if strategyID == "" {
		strategyID = seal.StrategyPassphrase
	}
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if err := enforceTenantScope(ctx, tenantID, "initialize"); err != nil {
		return nil, err
	}

	var initOpts tenantBarrierInitOptions
	for _, o := range opts {
		o(&initOpts)
	}
	// No built-in strategy honors a key reference: an init naming one with a
	// reference is refused before anything is prepared or claimed.
	if err := seal.CheckKeyRef(string(clusterseal.TenantBarrier(tenantID)), strategyID, initOpts.keyRef); err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "strategy", Err: err}
	}
	// A key reference is kept only by a claimed, verified statement: an init
	// naming one without it is refused before any provider is asked.
	if err := s.requireDurableKeyRef(tenantID, initOpts.statement, initOpts.keyRef); err != nil {
		return nil, err
	}

	// Governance: the tenant must be entitled to the requested barrier mode.
	// Dedicated modes (none/passphrase/shamir/hardware) are gated by
	// AllowedBarrierModes; the shared system-barrier option by SystemBarrierQuota.
	if err := s.CheckBarrierMode(ctx, tenantID, strategyID); err != nil {
		return nil, err
	}

	// Shamir takes a dedicated path: it cannot be resolved through the
	// zero-arg strategy registry because it must carry the requested
	// threshold/total, and its initialization RETURNS the generated shares.
	// It is admitted by the owner's init statement exactly like every other
	// strategy.
	if strategyID == seal.StrategyShamir {
		// completeTenantShamir clears the provider record once the barrier
		// is keyed; preparing a split clears nothing.
		return s.tenantBarrierInitShamir(ctx, tenantID, threshold, shares, roster, initOpts)
	}

	// A roster makes sense only for Shamir, which splits its unseal key to
	// the holders it names; refuse it explicitly on any other strategy
	// rather than silently discarding it (go-qrdb#560-style review finding:
	// a caller-supplied roster going nowhere must never look like success).
	if roster != nil && len(roster.Officers) > 0 {
		return nil, &RosterRequiresShamirError{Strategy: string(strategyID)}
	}

	// Verify the tenant exists in metadata.
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	// The provider's answer is recorded only once this init has committed: a
	// rejected init configures no barrier and must not replace the status of
	// the one that is active.
	resolved, attempt, err := s.resolveStrategy(ctx, tenantID, strategyID, initOpts.keyRef, 1)
	defer s.keyAttempts.abandon(attempt)
	if err != nil {
		return nil, s.failedOwnerAnswer(ctx, tenantID, attempt, err)
	}
	strategy := resolved.Strategy

	// A passphrase credential requires caller-supplied key material; every
	// other kind is released by the strategy's own wrapping key.
	if resolved.Credential == seal.CredentialPassphrase && len(passphrase) == 0 {
		return nil, ErrEmptyPassphrase
	}

	// Build credentials. For a passphrase credential the Secret carries
	// the tenant admin's passphrase, copied into protected memory (the
	// caller's slice is borrowed, not consumed) and destroyed once the
	// initialization has used it. For every other kind the Credentials
	// struct is empty (the strategy's KEK handles wrapping).
	creds := seal.Credentials{}
	if resolved.Credential == seal.CredentialPassphrase {
		var err error
		if creds, err = seal.CredentialsFor(ctx, passphrase); err != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "credentials", Err: err}
		}
		defer seal.DestroyCredentials(creds)
	}

	// Claim the owner's signed init statement before any key exists, so a
	// concurrent init with other parameters loses here and every other node
	// serving the barrier initializes its own key from the record. The lock
	// keeps this node's watcher from initializing the barrier the statement
	// just announced underneath this call.
	defer s.lockInit(tenantID)()
	// Every answer is committed under this lock. A release a newer attempt
	// (a watcher's refusal, say) superseded while the provider was asked
	// claims, registers and initializes nothing.
	ownerConfig := barrierKeyConfig{strategy: strategyID, keyRef: initOpts.keyRef, epoch: 1}
	// A tenant retired while its provider was asked is answered as retired,
	// before any superseded answer (retirement clears the provider record
	// under this lock).
	if attempt != nil {
		if liveErr := s.liveTenant(ctx, tenantID); liveErr != nil {
			s.keyAttempts.abandon(attempt)
			return nil, liveErr
		}
	}
	if !s.keyAttempts.current(attempt) {
		return nil, s.supersededAnswer(tenantID, attempt, &ownerConfig,
			&BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrAlreadyInitialized})
	}
	// A barrier this node already keyed is refused before anything names
	// this init's terms: an init the registry would refuse below writes no
	// marker and claims no first statement binding the barrier to a key it
	// was never keyed with.
	probed, err := s.requireUninitialized(ctx, tenantID, strategy)
	if err != nil {
		return nil, err
	}
	if err := s.claimInit(ctx, info, initOpts.statement, strategyID, initOpts.keyRef); err != nil {
		if probed {
			s.releaseProbedBarrier(ctx, tenantID)
		}
		return nil, err
	}

	// Register a sealed shell when the tenant barrier is not yet
	// registered. An already-registered tenant is reused. (We inline
	// register-shell+init against the registry rather than importing
	// pkg/bootstrap, which depends on pkg/tenant and would form an import
	// cycle.)
	if _, err := s.registry.GetTenant(tenantID); err != nil {
		// Register a durable, barrier-isolated tenant that honors the
		// caller-supplied strategy. RegisterTenantPooledWithStrategy uses
		// the same Pebble volume-pool layout as the inherit-the-system
		// default (RegisterBarrierTenant) so the per-tenant barrier store
		// survives a restart; the only difference is that the tenant's DEK
		// is sealed with the resolved per-tenant strategy instead of the
		// system's.
		if _, regErr := s.registry.RegisterTenantPooledWithStrategy(ctx, tenantID, strategy); regErr != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "register", Err: regErr}
		}
		s.logger.Info("tenant barrier registered",
			slog.String("tenant_id", tenantID),
			slog.String("strategy", string(strategyID)))
	}

	// Honor an EXPLICIT strategy choice even on a node where the tenant's
	// barrier shell was pre-registered at CreateTenant with the node's
	// default strategy set: initialization then runs against exactly the
	// requested strategy (StorageBarrier.InitializeWithStrategy) instead of
	// silently falling back to whatever the shell carries — the silent
	// fallback made `barrier-init --strategy none` fail with "empty
	// credentials for deferred-passphrase strategy" on the tenant's create
	// node while succeeding on every other node. An empty strategyID keeps
	// the legacy best-strategy selection unchanged.
	var initErr error
	if strategyID != "" {
		initErr = s.registry.InitializeTenantWithStrategy(ctx, tenantID, strategy, creds)
	} else {
		initErr = s.registry.InitializeTenant(ctx, tenantID, creds)
	}
	if initErr != nil {
		// A typed outcome the released strategy answers while keying the
		// barrier is the provider's answer: recorded, and sanitized.
		return nil, s.keyUseFailure(tenantID, "initialize", attempt, initErr)
	}
	// The barrier now runs this configuration: its release replaces whatever
	// was recorded for an earlier one, and one without a key reference
	// clears it.
	if attempt == nil {
		s.keyAttempts.forget(tenantID)
	} else if !s.keyAttempts.commit(attempt) {
		// Only a clearing (the tenant's teardown) can land between the check
		// above and here: the release is not published, and the caller is
		// told so -- as retired when the tenant is gone.
		if liveErr := s.liveTenant(ctx, tenantID); liveErr != nil {
			return nil, liveErr
		}
		return nil, s.supersededAnswer(tenantID, attempt, nil, nil)
	}

	s.logger.Info("tenant barrier initialized",
		slog.String("tenant_id", tenantID),
		slog.String("strategy", string(strategyID)))
	// The init has committed: a completion the request's deadline cut short
	// answers admin_pending, as a Shamir init's does, and carries on.
	adminPending := false
	if err := s.barrierReadyAfterInit(ctx, tenantID, AdminCompletionWithin); err != nil {
		if !errors.Is(err, ErrTenantAdminPending) {
			return nil, err
		}
		adminPending = true
	}

	return &TenantBarrierInitResult{
		TenantID:     tenantID,
		Strategy:     string(strategyID),
		AdminPending: adminPending,
	}, nil
}

// tenantBarrierInitShamir registers (when needed) and initializes a per-tenant
// barrier with an M-of-N Shamir scheme, returning the generated shares. The
// shares are returned to the caller exactly once and are never persisted;
// subsequent unsealing requires a quorum of authenticated holders
// (TenantBarrierQuorumSubmit).
//
// threshold/total are validated by seal.NewShamirStrategy (threshold >= 2 and
// <= total) inside RegisterTenantPooledShamir, so invalid parameters surface as
// a register-phase BarrierError. A QuorumTTL of zero lets the barrier fall back
// to the default share-holder quorum TTL.
func (s *TenantService) tenantBarrierInitShamir(
	ctx context.Context,
	tenantID string,
	threshold, total int,
	roster *TenantBarrierShamirRoster,
	initOpts tenantBarrierInitOptions,
) (*TenantBarrierInitResult, error) {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	// A bad factor policy is a pure, side-effect-free check: refuse it
	// before touching the registry or any officer, exactly like a bad CSR
	// or role in the roster itself (validateOfficerCredentials, below).
	if roster != nil && roster.Policy != "" && !roster.Policy.Valid() {
		return nil, &InvalidFactorPolicyError{Policy: string(roster.Policy)}
	}

	// The tenant's holder authority must be installed on the barrier before
	// initialization: it is the distributor that seals each holder's share
	// envelope and the verifier that authenticates every later submission.
	if s.holderDeps == nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrCeremonyDistributorNotConfigured}
	}

	// A Shamir init is two requests. The first carries no statement: it
	// splits a fresh unseal key to the holders and returns its check value
	// and roster, leaving the barrier sealed and keyless. The second carries
	// the owner's statement signing exactly those, and keys the barrier. A
	// tenant whose init needs no statement completes on the echoed split
	// alone (WithPreparedShamir).
	defer s.lockInit(tenantID)()
	if len(initOpts.statement) > 0 || initOpts.shamirSplit != nil {
		return s.completeTenantShamir(ctx, info, initOpts)
	}
	// A marker a referenced init left binds the barrier to that init's
	// terms: the completion refuses a Shamir statement under it, so the
	// prepare refuses before it registers a barrier, an officer or a share
	// that completion could never key.
	if _, err := s.markKeyRef(ctx, tenantID, seal.StrategyShamir, ""); err != nil {
		return nil, err
	}

	tb, lookupErr := s.registry.GetTenant(tenantID)
	if lookupErr != nil {
		if _, regErr := s.registry.RegisterTenantPooledShamir(ctx, tenantID, threshold, total, 0); regErr != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "register", Err: regErr}
		}
		s.logger.Info("tenant barrier registered",
			slog.String("tenant_id", tenantID),
			slog.String("strategy", string(seal.StrategyShamir)),
			slog.Int("threshold", threshold),
			slog.Int("total", total))
		tb, lookupErr = s.registry.GetTenant(tenantID)
		if lookupErr != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: lookupErr}
		}
		// A barrier this node held no registry entry for may still keep a
		// root key in its pooled store (a restart, or a release): it refuses
		// the prepare, which then leaves it unregistered again.
		if err := requireNoRootKey(ctx, tenantID, tb); err != nil {
			s.releaseProbedBarrier(ctx, tenantID)
			return nil, err
		}
	} else {
		// The tenant's barrier shell was already registered -- typically by
		// `tenant create` itself, with the node's default (non-Shamir)
		// strategy. Refuse BEFORE any reconfiguration or registration when
		// it is ALREADY initialized: ReconfigureTenantShamir mutates the
		// barrier's live strategy/config in place, and registering new
		// officers against an already-keyed barrier would both sign and
		// persist certificates for holders who were never actually going
		// to receive a share, since InitializeShamir itself would still
		// refuse with ErrAlreadyInitialized -- by then too late to undo the
		// strategy swap or the new registrations. A re-init attempt must
		// leave the threshold, config and holder set it is re-initializing
		// AGAINST completely unchanged.
		if initAt := tb.Barrier().Status().InitializedAt; !initAt.IsZero() {
			return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrAlreadyInitialized}
		}
		// A cold barrier whose metadata is missing reports no
		// initialization time; its root key record still refuses.
		if err := requireNoRootKey(ctx, tenantID, tb); err != nil {
			return nil, err
		}
		// Honor this EXPLICIT --strategy shamir choice over whatever the
		// shell carries, exactly like the passphrase/none path above does
		// via InitializeTenantWithStrategy.
		if reconfigErr := s.registry.ReconfigureTenantShamir(tenantID, threshold, total, 0); reconfigErr != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "register", Err: reconfigErr}
		}
	}

	holders, tcErr := s.tenantCeremony(tenantID)
	if tcErr != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "ceremony-service", Err: tcErr}
	}

	// The inline roster (docs/multi-tenancy/cli.md): a dedicated tenant's own
	// IAM is encrypted behind the very barrier its officers exist to help
	// initialize, so -- exactly like the system barrier's "qrdb init" --
	// InitializeShamirWithRoster validates every officer as one pure batch,
	// registers them atomically with initialization through the SAME holder
	// engine standalone officer registration (TenantBarrierOfficerRegister)
	// uses, and rolls every one of them back on any later failure --
	// registration, signing, or InitializeShamir itself -- leaving nothing
	// persisted. roster == nil (or empty) is the pre-enrolled-holders path:
	// every holder was already registered standalone, so there is nothing
	// to validate or register here, only the initialization that follows.
	var officers []ceremony.OfficerConfig
	policy := seal.FactorPolicy("")
	if roster != nil {
		officers = roster.Officers
		policy = roster.Policy
	}
	enroller := ""
	if id := auth.IdentityFromContext(ctx); id != nil {
		enroller = id.Subject
	}

	var holderCerts []TenantBarrierHolderCert
	var res *seal.ShamirInitParams
	if len(officers) > 0 {
		var results []*ceremony.RegisterOfficerResult
		res, results, err = holders.PrepareShamirWithRoster(ctx, tb.Barrier(), officers, enroller, policy)
		if err != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
		}
		holderCerts = make([]TenantBarrierHolderCert, len(results))
		for i, reg := range results {
			holderCerts[i] = TenantBarrierHolderCert{
				Username: officers[i].Username,
				Role:     string(reg.Role),
				CertPEM:  string(reg.CertPEM),
			}
		}
	} else {
		// The holder authority runs the initialization, marked in flight:
		// the barrier reads the holder set twice, to validate and to
		// split, and a registration or unenrolment between the two is
		// refused until it has finished (ceremony.ErrInitializationInProgress).
		res, err = holders.PrepareShamir(ctx, tb.Barrier(), policy)
		if err != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
		}
	}

	s.logger.Info("tenant shamir barrier prepared",
		slog.String("tenant_id", tenantID),
		slog.Int("threshold", res.Threshold),
		slog.Int("total", res.TotalShares))

	return &TenantBarrierInitResult{
		TenantID:       tenantID,
		Strategy:       string(seal.StrategyShamir),
		Threshold:      res.Threshold,
		TotalShares:    res.TotalShares,
		ShareCount:     res.ShareCount,
		Holders:        holderCerts,
		UnsealKeyCheck: res.UnsealKeyCheck,
		Roster:         res.Roster,
	}, nil
}

// completeTenantShamir is the second request of a Shamir tenant barrier
// init. It claims the owner's statement, which must sign exactly the split
// the first request prepared on this node, and only then keys the barrier
// under it. A statement for another split is refused before anything is
// written, and the barrier stays sealed with its prepared split. Without a
// statement it completes the echoed split (WithPreparedShamir) only for a
// tenant whose init needs none, as claimInit decides for every strategy.
func (s *TenantService) completeTenantShamir(ctx context.Context, info *TenantInfo, initOpts tenantBarrierInitOptions) (*TenantBarrierInitResult, error) {
	tenantID := info.ID
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrShamirNotPrepared}
	}
	prepared, ok := tb.Barrier().PreparedShamir()
	if !ok {
		return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrShamirNotPrepared}
	}
	if split := initOpts.shamirSplit; split != nil {
		if err := split.matches(prepared); err != nil {
			return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
		}
	}
	// A key-reference marker binds every completion, with a statement or
	// without one and with or without a book: a barrier marked for a
	// reference is never keyed under the holder roster, and a marker that
	// cannot be read keys nothing.
	if _, err := s.markKeyRef(ctx, tenantID, seal.StrategyShamir, ""); err != nil {
		return nil, err
	}
	if s.initBook != nil {
		switch {
		case len(initOpts.statement) > 0:
			if err := s.initBook.ClaimTenantShamirInit(ctx, tenantID, prepared, initOpts.statement); err != nil {
				return nil, err
			}
			if err := s.requireFirstInitTerms(ctx, tenantID, seal.StrategyShamir, ""); err != nil {
				return nil, err
			}
			s.logger.Info("tenant barrier init statement claimed",
				slog.String("tenant_id", tenantID),
				slog.String("strategy", string(seal.StrategyShamir)))
		case info.IsolationType == IsolationRaft:
			return nil, &InitStatementRequiredError{TenantID: tenantID}
		default:
			if err := s.requireNoInitStatement(ctx, tenantID); err != nil {
				return nil, err
			}
		}
	}
	if err := tb.Barrier().CompleteShamir(ctx, prepared.Roster, prepared.UnsealKeyCheck); err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
	}
	// The barrier now runs a Shamir configuration, which asks no key
	// provider: nothing recorded for an earlier configuration describes it.
	// Cleared here, under the init lock, once the init has committed, never
	// when a split is only prepared.
	s.keyAttempts.forget(tenantID)

	s.logger.Info("tenant shamir barrier initialized",
		slog.String("tenant_id", tenantID),
		slog.Int("threshold", prepared.Threshold),
		slog.Int("total", prepared.TotalShares))
	// The barrier is keyed and the init committed: a first admin the home
	// group cannot complete yet is a pending outcome, not a failure, so the
	// caller keeps this init's holder certificates and the holders unseal
	// the other nodes, whose unseal and status reads complete the admin.
	adminPending := false
	if err := s.barrierReadyAfterInit(ctx, tenantID, AdminCompletionOnce); err != nil {
		if !errors.Is(err, ErrTenantAdminPending) {
			return nil, err
		}
		adminPending = true
		s.logger.Info("tenant first admin pending until the tenant's home group can complete it",
			slog.String("tenant_id", tenantID))
	}

	return &TenantBarrierInitResult{
		TenantID:       tenantID,
		Strategy:       string(seal.StrategyShamir),
		Threshold:      prepared.Threshold,
		TotalShares:    prepared.TotalShares,
		ShareCount:     prepared.ShareCount,
		UnsealKeyCheck: prepared.UnsealKeyCheck,
		Roster:         prepared.Roster,
		AdminPending:   adminPending,
	}, nil
}

// resolveStrategy asks the BarrierKeyProvider for the strategy that seals this
// node's key for tenantID's barrier at epoch. A strategy the provider does not
// know is InvalidStrategyError, naming what it does know; any other provider
// failure is a BarrierError carrying the cause, except that a refusal and an
// unavailable provider carry only their outcome and the barrier
// (providerFailure). For a barrier with a key reference the strategy must keep
// the key in protected memory (seal.BarrierKeyStrategy.CheckProtected), and a
// release, a refusal and an unavailable provider come back as a keyAttempt
// for the caller to commit to TenantBarrierStatus once the configuration it
// was asked for is the barrier's (nil when there is no key reference or the
// answer is none of the outcomes). The caller settles a returned attempt
// exactly once, by commit or abandon. A built-in strategy named with a key
// reference is refused with *seal.KeyRefNotHonoredError before the provider
// is asked (seal.CheckKeyRef).
func (s *TenantService) resolveStrategy(ctx context.Context, tenantID string, id seal.StrategyID, keyRef string, epoch uint64) (seal.BarrierKeyStrategy, *keyAttempt, error) {
	req := seal.BarrierKeyRequest{
		Barrier:    string(clusterseal.TenantBarrier(tenantID)),
		NodeID:     s.nodeID,
		StrategyID: id,
		KeyRef:     keyRef,
		Epoch:      epoch,
	}
	// A key-reference marker that names other terms, or cannot be read,
	// refuses the request before any provider is asked.
	if err := s.matchKeyRefMarker(ctx, tenantID, id, keyRef); err != nil {
		return seal.BarrierKeyStrategy{}, nil, err
	}
	// A built-in strategy is bound to no key reference: one named with a
	// reference is refused before any provider is asked.
	if err := seal.CheckKeyRef(req.Barrier, id, keyRef); err != nil {
		return seal.BarrierKeyStrategy{}, nil, &BarrierError{TenantID: tenantID, Op: "strategy", Err: err}
	}
	// The attempt's order and time are taken before the provider is asked, so
	// an answer that arrives late cannot pass for one asked after it.
	var attempt *keyAttempt
	if keyRef != "" {
		attempt = s.keyAttempts.begin(tenantID, barrierKeyConfig{strategy: id, keyRef: keyRef, epoch: epoch})
	}
	resolved, err := s.keyProvider.BarrierStrategy(ctx, req)
	// A provider outcome is read before any cause it wraps: an outage whose
	// cause names the provider's strategies is an outage, recorded as one,
	// and none of what it wraps reaches the caller.
	if outcome, ok := seal.BarrierKeyOutcomeOf(err); err != nil && ok {
		return seal.BarrierKeyStrategy{}, attempt.answer(outcome, seal.CustodyNone),
			&BarrierError{TenantID: tenantID, Op: "strategy", Err: s.providerFailure(tenantID, req.Barrier, err)}
	}
	if err == nil && resolved.Strategy == nil {
		err = ErrNilBarrierStrategy
	}
	if err == nil {
		err = resolved.CheckProtected(req)
	}
	if err == nil && keyRef != "" {
		err = checkResolvedStrategy(req.Barrier, id, resolved.Strategy.ID(), keyRef)
	}
	if err == nil && keyRef != "" && resolved.Credential != seal.CredentialNone {
		// A referenced strategy takes no credential from a caller: one that
		// asks for a passphrase or shares would seal under what the caller
		// sends, not under the key the reference names (plan 2574 slice 1).
		// Refused before anything is claimed or keyed. The barrier refuses
		// to open under what the provider answered, so the attempt is
		// recorded as a refusal: a re-resolution of a configuration that was
		// released before shows the refusal and its time, not the earlier
		// release (docs/SPEC.md, barrier-key-provider).
		return seal.BarrierKeyStrategy{}, attempt.answer(seal.BarrierKeyRefused, seal.CustodyNone),
			&BarrierError{TenantID: tenantID, Op: "strategy", Err: &seal.KeyRefNotHonoredError{Barrier: req.Barrier, Strategy: id}}
	}
	if err != nil {
		// None of the outcomes: nothing is recorded for this attempt.
		s.keyAttempts.abandon(attempt)
		var notRegistered *seal.StrategyNotRegisteredError
		if errors.As(err, &notRegistered) {
			available := make([]string, len(notRegistered.Available))
			for i, n := range notRegistered.Available {
				available[i] = string(n)
			}
			return seal.BarrierKeyStrategy{}, nil, &InvalidStrategyError{Strategy: string(id), Available: available}
		}
		return seal.BarrierKeyStrategy{}, nil, &BarrierError{TenantID: tenantID, Op: "strategy", Err: err}
	}
	return resolved, attempt.answer(seal.BarrierKeyReleased, resolved.Custody), nil
}

// checkResolvedStrategy checks the strategy a provider returned for a
// barrier with a key reference where it is selected, not only the one asked
// for: a built-in strategy (none above all, which passes CheckProtected)
// honors no reference, and any strategy but the signed one would wrap the
// barrier's key under terms its owner never signed.
func checkResolvedStrategy(barrier string, requested, resolved seal.StrategyID, keyRef string) error {
	if err := seal.CheckKeyRef(barrier, resolved, keyRef); err != nil {
		return err
	}
	if resolved != requested {
		return &strategyMismatchError{barrier: barrier, requested: requested, resolved: resolved}
	}
	return nil
}

// strategyMismatchError reports a provider that answered a request for one
// strategy with another.
type strategyMismatchError struct {
	barrier             string
	requested, resolved seal.StrategyID
}

// Error returns a human-readable description.
func (e *strategyMismatchError) Error() string {
	return fmt.Sprintf("tenant: the key provider answered barrier %q's strategy %q with %q", e.barrier, e.requested, e.resolved)
}

// providerFailure logs what the key provider answered for tenantID's barrier
// and returns what a caller may see. A refusal or an unavailable provider
// becomes a fresh typed error naming only the outcome and the barrier: the
// provider's reason and the failure behind an outage stay in this node's log,
// out of every client answer and out of reach of errors.As (docs/SPEC.md,
// barrier-key-provider). Any other failure is returned as it is.
func (s *TenantService) providerFailure(tenantID, barrier string, err error) error {
	outcome, ok := seal.BarrierKeyOutcomeOf(err)
	if !ok {
		return err
	}
	if outcome == seal.BarrierKeyRefused {
		reason := ""
		var refused *seal.BarrierKeyRefusedError
		if errors.As(err, &refused) {
			reason = refused.Reason
		}
		s.logger.Warn("tenant barrier key release refused",
			slog.String("tenant_id", tenantID), slog.String("reason", reason), slog.Any("error", err))
		return &seal.BarrierKeyRefusedError{Barrier: barrier}
	}
	// The outage's text names only its barrier, so its cause is logged
	// on its own.
	var cause error
	var down *seal.BarrierKeyUnavailableError
	if errors.As(err, &down) {
		cause = down.Err
	}
	s.logger.Warn("tenant barrier key provider unavailable",
		slog.String("tenant_id", tenantID), slog.Any("error", err), slog.Any("cause", cause))
	return &seal.BarrierKeyUnavailableError{Barrier: barrier}
}

// supersededAnswer is what a request for tenantID's barrier answers once att,
// its provider attempt, has been superseded -- by a newer attempt, a changed
// statement or a clearing -- so the strategy it was answered with goes
// unused (docs/plans/2697.md, R4, R6, R7). stated is the configuration the
// barrier's verified statement names now (the owner's own configuration for
// an owner init; nil when nothing is stated). The record answers only when
// it supersedes att and was decided for stated: its refusal then; or, when
// it is a release for att's own configuration, repeated, what the same call
// repeated on a barrier that release opened or initialized answers, while
// the barrier is still so. A refusal recorded before att, or for terms the
// statement no longer names, decided nothing for the current statement:
// the answer is then an unavailable provider, to be asked again. None names
// more than the barrier. The init lock is held.
func (s *TenantService) supersededAnswer(tenantID string, att *keyAttempt, stated *barrierKeyConfig, repeated error) error {
	barrier := string(clusterseal.TenantBarrier(tenantID))
	rec, ok := s.keyAttempts.record(tenantID)
	decided := ok && att != nil && stated != nil && rec.config == *stated && s.keyAttempts.supersedes(rec, true, att)
	switch {
	case decided && rec.status.Outcome == string(seal.BarrierKeyRefused):
		return &BarrierError{TenantID: tenantID, Op: "strategy", Err: &seal.BarrierKeyRefusedError{Barrier: barrier}}
	case decided && rec.status.Outcome == string(seal.BarrierKeyReleased) && rec.config == att.config &&
		s.repeatedHolds(tenantID, repeated):
		return repeated
	}
	return &BarrierError{TenantID: tenantID, Op: "strategy", Err: &seal.BarrierKeyUnavailableError{Barrier: barrier}}
}

// keyProviderStatus is the key provider outcome tenantID's status reports:
// the last one recorded, and only while the barrier's verified statement
// names the strategy, key reference and epoch that outcome answered. A
// statement that names no key reference, another one, or a later epoch not
// yet asked about -- or no statement at all -- has no recorded outcome, so
// none is reported (docs/SPEC.md, barrier-key-provider): a record kept from
// an earlier configuration describes nothing the barrier runs. Nor is one
// reported while the statement cannot be read or verified: a record is
// reported only once its strategy, reference and epoch verify. A
// composition with no init book leaves the record as it is.
func (s *TenantService) keyProviderStatus(ctx context.Context, tenantID string) *BarrierKeyProviderStatus {
	if marked, decided := s.keyRefMarkerStatus(ctx, tenantID); decided {
		return marked
	}
	rec, ok := s.keyAttempts.record(tenantID)
	if !ok {
		return nil
	}
	if s.initBook != nil {
		// A statement that cannot be read or verified confirms nothing: the
		// record is not reported until its configuration verifies again.
		terms, found, err := s.initBook.TenantInit(ctx, tenantID)
		if err != nil || !found || rec.config != (barrierKeyConfig{strategy: terms.StrategyID, keyRef: terms.KeyRef, epoch: terms.Epoch}) {
			return nil
		}
	}
	st := rec.status
	return &st
}

// repeatedHolds reports whether tenantID's barrier is in the state a
// repeated request answering repeated finds: open for ErrAlreadyUnsealed,
// initialized otherwise. A release is no proof the newer request finished:
// it may have failed after it, or found the barrier initialized and left it
// sealed, so the request whose work is still undone is asked again.
func (s *TenantService) repeatedHolds(tenantID string, repeated error) bool {
	st, err := s.registry.TenantStatus(tenantID)
	if err != nil || st.InitializedAt.IsZero() {
		return false
	}
	return !errors.Is(repeated, seal.ErrAlreadyUnsealed) || !st.Sealed
}

// keyUseFailure is what a request answers when the strategy its provider
// released fails while it keys or opens tenantID's barrier (op). A typed
// outcome (a refusal or an outage the strategy reports as it uses the key)
// is the provider's answer as one from BarrierStrategy is: recorded for att
// and returned through providerFailure, so neither the reason nor the cause
// reaches a caller. Any other failure is wrapped as it is. The init lock is
// held.
func (s *TenantService) keyUseFailure(tenantID, op string, att *keyAttempt, err error) error {
	outcome, ok := seal.BarrierKeyOutcomeOf(err)
	if !ok {
		return &BarrierError{TenantID: tenantID, Op: op, Err: err}
	}
	s.keyAttempts.fail(att, outcome)
	return &BarrierError{TenantID: tenantID, Op: op,
		Err: s.providerFailure(tenantID, string(clusterseal.TenantBarrier(tenantID)), err)}
}

// liveTenant reports, under tenantID's init lock, whether the tenant still
// has a live record. Retirement takes the same lock to clear the provider
// record, so a request that finds the tenant gone registers nothing, and one
// that registered first is torn down by the retirement after it. A tenant
// found gone is cleared again.
func (s *TenantService) liveTenant(ctx context.Context, tenantID string) error {
	if _, err := s.GetTenant(ctx, tenantID); err != nil {
		if errors.Is(err, ErrTenantNotFound) {
			s.keyAttempts.forget(tenantID)
		}
		return err
	}
	return nil
}

// failedOwnerAnswer is what an owner init answers when resolving its
// strategy failed with err. A provider that was asked (att is its attempt)
// may have answered after the tenant was retired: under the init lock, where
// retirement clears the provider record, a tenant found gone answers as
// retired whatever the provider said -- a refusal or an outage included
// (docs/plans/2697.md, R8). Otherwise err is the answer.
func (s *TenantService) failedOwnerAnswer(ctx context.Context, tenantID string, att *keyAttempt, err error) error {
	if att == nil {
		return err
	}
	defer s.lockInit(tenantID)()
	if liveErr := s.liveTenant(ctx, tenantID); liveErr != nil {
		return liveErr
	}
	return err
}

// requireUninitialized refuses an owner init of tenantID once this node's
// registered barrier for it is initialized, with the
// seal.ErrAlreadyInitialized the registry answers such an init. The
// barrier's own root key record decides, not its initialization metadata: a
// cold barrier whose metadata is missing or unreadable reports no
// initialization time, but its root key still refuses the init, and this
// check refuses it before a marker or a statement names the init's terms. A
// failure to read the record refuses the init. A barrier not registered here
// is not thereby unkeyed -- a restart, or a release, drops the registry
// entry while the pooled store keeps the root key -- so it is registered
// over its pooled store with strategy, as the init registers it, and its
// record read the same way; probed reports that this check registered it,
// and a refused barrier it registered is released again. The caller holds
// tenantID's init lock.
func (s *TenantService) requireUninitialized(ctx context.Context, tenantID string, strategy seal.SealingStrategy) (probed bool, err error) {
	refused := &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrAlreadyInitialized}
	if st, err := s.registry.TenantStatus(tenantID); err == nil && !st.InitializedAt.IsZero() {
		return false, refused
	}
	tb, err := s.registry.GetTenant(tenantID)
	switch {
	case errors.Is(err, seal.ErrTenantNotFound):
		if tb, err = s.registry.RegisterTenantPooledWithStrategy(ctx, tenantID, strategy); err != nil {
			return false, &BarrierError{TenantID: tenantID, Op: "register", Err: err}
		}
		probed = true
	case err != nil:
		return false, &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
	}
	if err := requireNoRootKey(ctx, tenantID, tb); err != nil {
		if probed {
			s.releaseProbedBarrier(ctx, tenantID)
		}
		return false, err
	}
	return probed, nil
}

// requireNoRootKey refuses with seal.ErrAlreadyInitialized when tb's store
// holds a root key record. ExportSealedBlob reads the record, sealed or not:
// ErrNotInitialized is its absence, any other error a read failure that
// refuses as well.
func requireNoRootKey(ctx context.Context, tenantID string, tb *seal.TenantBarrier) error {
	_, err := tb.Barrier().ExportSealedBlob(ctx)
	switch {
	case errors.Is(err, seal.ErrNotInitialized):
		return nil
	case err != nil:
		return &BarrierError{TenantID: tenantID, Op: "initialize", Err: err}
	default:
		return &BarrierError{TenantID: tenantID, Op: "initialize", Err: seal.ErrAlreadyInitialized}
	}
}

// releaseProbedBarrier releases tenantID's barrier, registered here only to
// read its root key record, for an init that was then refused: a refused
// init leaves no barrier registered. A release that fails is logged; the
// barrier then stays registered, sealed and unkeyed by this init.
func (s *TenantService) releaseProbedBarrier(ctx context.Context, tenantID string) {
	if err := s.registry.ReleaseTenant(ctx, tenantID); err != nil {
		s.logger.Warn("tenant barrier registered for a refused init not released",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
	}
}

// keyAttemptOrder is when a provider was asked: its place among every
// attempt on this node and the time, in UTC to the second, it began.
type keyAttemptOrder struct {
	seq uint64
	at  time.Time
}

// barrierKeyConfig is the barrier configuration a provider was asked about.
type barrierKeyConfig struct {
	strategy seal.StrategyID
	keyRef   string
	epoch    uint64
}

// keyAttempt is one provider request for a tenant barrier's configuration
// and, once answered, its outcome: a release (with the custody it declared),
// a refusal or an unavailable provider. A refusal's reason is logged, never
// recorded. An attempt with no outcome records nothing.
type keyAttempt struct {
	tenantID string
	config   barrierKeyConfig
	order    keyAttemptOrder
	outcome  seal.BarrierKeyOutcome
	custody  seal.Custody
	// settled is set, under barrierKeyAttempts.mu, by the commit or abandon
	// that settles the attempt.
	settled bool
}

// answer records what the provider answered att and returns att; a nil att
// stays nil.
func (att *keyAttempt) answer(outcome seal.BarrierKeyOutcome, custody seal.Custody) *keyAttempt {
	if att == nil {
		return nil
	}
	att.outcome, att.custody = outcome, custody
	return att
}

// keyAttemptRecord is the last committed answer for a tenant barrier and
// the configuration it answered, or (cleared) the point after which only a
// newer attempt may be recorded. seq is the order of whichever was last.
type keyAttemptRecord struct {
	config  barrierKeyConfig
	status  BarrierKeyProviderStatus
	seq     uint64
	cleared bool
}

// barrierKeyAttempts is the last provider outcome per tenant barrier with a
// key reference, for the configuration that barrier runs. Every attempt and
// every clearing takes the next seq, so an answer that completes after a
// newer one, or after the record was cleared, is not recorded. A clearing is
// kept only while an attempt begun before it is unsettled: a tenant with no
// attempt in flight and nothing recorded has no entry. Safe for concurrent
// use; the zero value is ready.
type barrierKeyAttempts struct {
	mu      sync.Mutex
	seq     uint64
	last    map[string]keyAttemptRecord
	pending map[string]int
}

// begin orders an attempt about to ask the provider about config for
// tenantID's barrier. The caller settles it exactly once, by commit or
// abandon.
func (a *barrierKeyAttempts) begin(tenantID string, config barrierKeyConfig) *keyAttempt {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seq++
	if a.pending == nil {
		a.pending = make(map[string]int)
	}
	a.pending[tenantID]++
	return &keyAttempt{
		tenantID: tenantID,
		config:   config,
		order:    keyAttemptOrder{seq: a.seq, at: time.Now().UTC().Truncate(time.Second)},
	}
}

// commit settles att, records its outcome as its barrier's last, and
// reports whether att is still the newest attempt for its barrier: no newer
// attempt has been recorded, and the record has not been cleared, since att
// began, and no answer for a later epoch has been recorded at all. A superseded attempt records nothing, and the strategy it was
// answered with must not be used. A nil att is current; one with no outcome
// is settled and records nothing. An answer for the configuration already
// recorded keeps the custody of its last release when it is a failure; an
// answer for another configuration replaces the record outright. Committing
// a settled attempt records nothing and reports it superseded.
func (a *barrierKeyAttempts) commit(att *keyAttempt) bool {
	if att == nil {
		return true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if att.settled {
		return false
	}
	defer a.settle(att)
	rec, ok := a.last[att.tenantID]
	if a.supersedes(rec, ok, att) {
		return false
	}
	if att.outcome == "" {
		return true
	}
	if a.last == nil {
		a.last = make(map[string]keyAttemptRecord)
	}
	if !ok || rec.cleared || rec.config != att.config {
		rec = keyAttemptRecord{config: att.config}
	}
	rec.seq = att.order.seq
	rec.status.Outcome = string(att.outcome)
	rec.status.AttemptedAt = att.order.at
	if att.outcome == seal.BarrierKeyReleased {
		rec.status.Custody = att.custody.String()
	}
	a.last[att.tenantID] = rec
	return true
}

// current reports, without settling att, whether att is still the newest
// attempt for its barrier: what commit would report now. A nil att is
// current; a settled one is not.
func (a *barrierKeyAttempts) current(att *keyAttempt) bool {
	if att == nil {
		return true
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if att.settled {
		return false
	}
	rec, ok := a.last[att.tenantID]
	return !a.supersedes(rec, ok, att)
}

// supersedes reports whether rec, att's barrier's record (ok when present),
// supersedes att: it was recorded or cleared after att began, or it answers
// a later epoch of the barrier's signed configuration than att asked about,
// however late that attempt was ordered. It reads rec and att alone, so
// a.mu need not be held.
func (a *barrierKeyAttempts) supersedes(rec keyAttemptRecord, ok bool, att *keyAttempt) bool {
	if !ok {
		return false
	}
	return rec.seq > att.order.seq || (!rec.cleared && rec.config.epoch > att.config.epoch)
}

// record returns the last committed answer for tenantID's barrier and the
// configuration it answered; ok is false when nothing is recorded or the
// record was cleared.
func (a *barrierKeyAttempts) record(tenantID string) (keyAttemptRecord, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.last[tenantID]
	if !ok || rec.cleared {
		return keyAttemptRecord{}, false
	}
	return rec, true
}

// fail records outcome, a refusal or an outage the strategy att released
// answered as it was used, as att's final outcome. An unsettled att is
// committed with it; a committed one replaces its own release only while
// that release is still the record (no newer attempt or clearing since).
// A nil att records nothing.
func (a *barrierKeyAttempts) fail(att *keyAttempt, outcome seal.BarrierKeyOutcome) {
	if att == nil {
		return
	}
	a.mu.Lock()
	settled := att.settled
	a.mu.Unlock()
	if !settled {
		att.outcome, att.custody = outcome, seal.CustodyNone
		a.commit(att)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.last[att.tenantID]
	if !ok || rec.cleared || rec.seq != att.order.seq {
		return
	}
	rec.status.Outcome = string(outcome)
	a.last[att.tenantID] = rec
}

// abandon settles att without recording it. A nil or settled att is left
// alone.
func (a *barrierKeyAttempts) abandon(att *keyAttempt) {
	if att == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !att.settled {
		a.settle(att)
	}
}

// settle marks att settled and, once its barrier has no attempt in flight,
// drops a clearing that no longer has an attempt to hold back. a.mu is held.
func (a *barrierKeyAttempts) settle(att *keyAttempt) {
	att.settled = true
	if a.pending[att.tenantID]--; a.pending[att.tenantID] > 0 {
		return
	}
	delete(a.pending, att.tenantID)
	if rec, ok := a.last[att.tenantID]; ok && rec.cleared {
		delete(a.last, att.tenantID)
	}
}

// forget clears what is recorded for tenantID, and any attempt begun before
// now: its barrier now runs a configuration without a key reference, or is
// gone. Only while such an attempt is in flight is the clearing kept.
func (a *barrierKeyAttempts) forget(tenantID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seq++
	if a.pending[tenantID] == 0 {
		delete(a.last, tenantID)
		return
	}
	if a.last == nil {
		a.last = make(map[string]keyAttemptRecord)
	}
	a.last[tenantID] = keyAttemptRecord{seq: a.seq, cleared: true}
}

// status returns a copy of tenantID's last outcome, or nil when none.
func (a *barrierKeyAttempts) status(tenantID string) *BarrierKeyProviderStatus {
	a.mu.Lock()
	defer a.mu.Unlock()
	rec, ok := a.last[tenantID]
	if !ok || rec.cleared {
		return nil
	}
	st := rec.status
	return &st
}

// TenantBarrierUnseal unseals the per-tenant barrier using the
// caller-supplied key material. The tenant must exist and its barrier must
// have been previously initialized. There is no derived credential
// fallback: empty key material is rejected with ErrEmptyPassphrase. The one
// exception is a barrier whose recorded strategy is seal.StrategyNone: it has
// no key, so it opens without one. A barrier whose strategy is unknown or
// cannot be read is no exception.
func (s *TenantService) TenantBarrierUnseal(ctx context.Context, tenantID string, key []byte) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	if err := enforceTenantOwner(ctx, tenantID, "unseal"); err != nil {
		return err
	}

	// Verify the tenant exists in metadata.
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return err
	}

	// Require caller-supplied key material unless the barrier's own record
	// says it has no key. There is no derived fallback.
	if len(key) == 0 && !s.sealedWithNone(tenantID) {
		return ErrEmptyPassphrase
	}

	// key is BORROWED: it is copied into protected memory and left for the
	// caller to wipe, and the credential is destroyed once the unseal has
	// used it.
	creds, err := seal.CredentialsFor(ctx, key)
	if err != nil {
		return &BarrierError{TenantID: tenantID, Op: "credentials", Err: err}
	}
	defer seal.DestroyCredentials(creds)

	if err := s.unsealBarrier(ctx, info, creds); err != nil {
		return err
	}
	if err := s.clearClusterSeal(ctx, tenantID); err != nil {
		return err
	}

	s.logger.Info("tenant barrier unsealed", slog.String("tenant_id", tenantID))
	s.notifyBarrierReady(ctx, tenantID)

	return nil
}

// sealedWithNone reports whether tenantID's root key is recorded as sealed
// with the none strategy. A barrier this node has not registered, one not yet
// initialized and one whose record cannot be read all report false.
func (s *TenantService) sealedWithNone(tenantID string) bool {
	st, err := s.registry.TenantStatus(tenantID)
	return err == nil && st.Strategy == seal.StrategyNone
}

// TenantBarrierSeal seals the per-tenant barrier, refusing further reads
// and writes against the tenant namespace until unsealed again. The tenant
// must exist and its barrier must have been previously initialized.
//
// For Shamir-protected barriers this method returns
// seal.ErrShamirBarrierRequiresQuorum wrapped in a BarrierError; a seal quorum
// of the tenant's share holders (TenantBarrierQuorumSubmit with seal.OpSeal)
// seals instead.
func (s *TenantService) TenantBarrierSeal(ctx context.Context, tenantID string) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	if err := enforceTenantOwner(ctx, tenantID, "seal"); err != nil {
		return err
	}

	if _, err := s.GetTenant(ctx, tenantID); err != nil {
		return err
	}

	// Gate Shamir barriers: sealing requires an M-of-N share-holder quorum.
	if tb, tbErr := s.registry.GetTenant(tenantID); tbErr == nil {
		if tb.Barrier().ActiveStrategy() == seal.StrategyShamir {
			return &BarrierError{
				TenantID: tenantID,
				Op:       "seal",
				Err:      seal.ErrShamirBarrierRequiresQuorum,
			}
		}
	}

	if err := s.sealTenant(ctx, tenantID); err != nil {
		return &BarrierError{TenantID: tenantID, Op: "seal", Err: err}
	}

	s.logger.Info("tenant barrier sealed", slog.String("tenant_id", tenantID))

	return nil
}

// TenantBarrierStatus reports the current sealed/initialized state and
// active strategy metadata of a per-tenant barrier. The tenant must exist;
// when the barrier has never been registered the response carries Sealed=
// true, Initialized=false, and an empty Strategy.
func (s *TenantService) TenantBarrierStatus(ctx context.Context, tenantID string) (*TenantBarrierStatus, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if err := enforceTenantScope(ctx, tenantID, "status"); err != nil {
		return nil, err
	}

	if _, err := s.GetTenant(ctx, tenantID); err != nil {
		return nil, err
	}

	st, err := s.registry.TenantStatus(tenantID)
	if err != nil {
		// Not registered yet — report a sealed, uninitialized barrier
		// rather than treating absence as an error. Callers can decide
		// whether to call TenantBarrierInit based on the Initialized flag.
		status := &TenantBarrierStatus{
			TenantID:    tenantID,
			Sealed:      true,
			Initialized: false,
			ClusterSeal: clusterseal.ReportOf(s.sealer, clusterseal.TenantBarrier(tenantID)),
			KeyProvider: s.keyProviderStatus(ctx, tenantID),
		}
		s.reportServingNodes(ctx, status)
		return status, nil
	}

	// A registered barrier may be initialized (auto-unseal/system-managed, or a
	// self-managed barrier the tenant admin has initialized) or registered but
	// not yet initialized (a fresh self-managed barrier). InitializedAt is the
	// authoritative signal: it is persisted at Initialize time and recovered on
	// a warm boot, so it stays non-zero even while the barrier is sealed.
	status := &TenantBarrierStatus{
		TenantID:        tenantID,
		Sealed:          st.Sealed,
		Initialized:     !st.InitializedAt.IsZero(),
		Strategy:        string(st.Strategy),
		HardwareBacked:  st.HardwareBacked,
		ShamirThreshold: st.ShamirThreshold,
		ShamirTotal:     st.ShamirTotal,
		ClusterSeal:     clusterseal.ReportOf(s.sealer, clusterseal.TenantBarrier(tenantID)),
		KeyProvider:     s.keyProviderStatus(ctx, tenantID),
	}
	if status.Initialized && !status.Sealed {
		s.notifyBarrierReady(ctx, tenantID)
		status.KeyFingerprint = s.barrierKeyFingerprint(ctx, tenantID)
	}
	s.reportServingNodes(ctx, status)
	return status, nil
}

// barrierKeyFingerprint reports this node's key fingerprint of tenantID's
// barrier, or "" when it cannot be read: the status still answers, and the
// failure is logged.
func (s *TenantService) barrierKeyFingerprint(ctx context.Context, tenantID string) string {
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return ""
	}
	fp, err := tb.Barrier().KeyFingerprint(ctx)
	if err != nil {
		s.logger.Debug("tenant barrier key unfingerprintable",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
		return ""
	}
	return fp
}

// TenantIDFromKey extracts the tenant ID from a metadata storage key.
// Returns an empty string if the key does not start with the metadata
// prefix.
func TenantIDFromKey(key string) string {
	if !strings.HasPrefix(key, metadataPrefix) {
		return ""
	}
	return key[len(metadataPrefix):]
}

// tenantCeremony returns the ScopedCeremonyService for the given tenant,
// constructing and registering it on first access. The backend priority is:
//
//  1. The tenant barrier's own StorageBarrier (when available and unsealed),
//     so that officer records are stored encrypted under the barrier.
//  2. The service-level store (s.store), scoped by the ceremony prefix, for
//     the pre-init officer enrollment phase when the barrier doesn't exist yet.
//     Officer registration must work BEFORE TenantBarrierInitWithStrategy is
//     called (design §6.1, §10.1).
//
// holderDeps must be non-nil; callers should guard this before calling.
func (s *TenantService) tenantCeremony(tenantID string) (*ceremony.ScopedCeremonyService, error) {
	if svc, ok := s.tenantCeremonies.Get(tenantID); ok {
		s.installHolderAuthority(tenantID, svc)
		return svc, nil
	}
	// Choose backend: prefer the tenant barrier's own storage when available
	// so officer records are barrier-encrypted at rest. Fall back to the
	// service-level store during the pre-init enrollment phase.
	var backend seal.StorageBackend
	if tb, err := s.registry.GetTenant(tenantID); err == nil {
		backend = tb.Barrier()
	} else {
		backend = s.store
	}
	svc, err := ceremony.NewTenantCeremonyService(tenantID, backend, *s.holderDeps, s.logger)
	if err != nil {
		return nil, err
	}
	s.tenantCeremonies.Set(tenantID, svc)
	s.installHolderAuthority(tenantID, svc)
	return svc, nil
}

// installHolderAuthority installs svc as the tenant barrier's distributor and
// holder verifier, when the barrier exists. It is idempotent, and runs on
// every lookup so a barrier re-registered after a restart is re-wired.
func (s *TenantService) installHolderAuthority(tenantID string, svc *ceremony.ScopedCeremonyService) {
	if tb, err := s.registry.GetTenant(tenantID); err == nil {
		tb.Barrier().SetCeremonyDistributor(svc)
		tb.Barrier().SetHolderVerifier(svc)
	}
}

// holderAuthority resolves the tenant's holder authority after the common
// argument, scope and existence checks every holder operation shares.
func (s *TenantService) holderAuthority(ctx context.Context, tenantID, op string) (*ceremony.ScopedCeremonyService, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if err := enforceTenantScope(ctx, tenantID, op); err != nil {
		return nil, err
	}
	if _, err := s.GetTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	if s.holderDeps == nil {
		return nil, &BarrierError{TenantID: tenantID, Op: op, Err: seal.ErrCeremonyDistributorNotConfigured}
	}
	tsvc, err := s.tenantCeremony(tenantID)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: op, Err: err}
	}
	return tsvc, nil
}

// TenantBarrierOfficerRegister enrols a share holder for the named tenant's
// barrier. The authenticated caller is recorded as the enroller and may not
// enrol itself.
func (s *TenantService) TenantBarrierOfficerRegister(ctx context.Context, tenantID string, req *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "officer-register")
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-register", Err: ceremony.ErrMissingUsername}
	}
	// A prepared split has fixed its roster: a holder registered before the
	// statement completes it would hold no share of the key.
	if tb, err := s.registry.GetTenant(tenantID); err == nil {
		if _, prepared := tb.Barrier().PreparedShamir(); prepared {
			return nil, &BarrierError{TenantID: tenantID, Op: "officer-register", Err: ceremony.ErrInitializationInProgress}
		}
	}
	r := *req
	if id := auth.IdentityFromContext(ctx); id != nil {
		r.Enroller = id.Subject
	}
	result, err := tsvc.RegisterOfficer(ctx, r)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-register", Err: err}
	}
	s.logger.Info("tenant share holder registered",
		slog.String("tenant_id", tenantID),
		slog.String("username", r.Username),
		slog.String("role", string(result.Role)))
	return result, nil
}

// TenantBarrierOfficerList returns every holder of the tenant barrier.
func (s *TenantService) TenantBarrierOfficerList(ctx context.Context, tenantID string) ([]*ceremony.OfficerStatus, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "officer-list")
	if err != nil {
		return nil, err
	}
	officers, err := tsvc.ListOfficers(ctx)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-list", Err: err}
	}
	return officers, nil
}

// TenantBarrierShareClaimBegin issues the claim nonce to a tenant holder.
func (s *TenantService) TenantBarrierShareClaimBegin(ctx context.Context, tenantID, username, callerCertThumbprint string) (*ceremony.ChallengeResponse, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "share-claim-begin")
	if err != nil {
		return nil, err
	}
	challenge, err := tsvc.BeginClaimShare(ctx, username, callerCertThumbprint)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "share-claim-begin", Err: err}
	}
	return challenge, nil
}

// TenantBarrierShareClaimComplete delivers the holder's share envelope exactly
// once.
func (s *TenantService) TenantBarrierShareClaimComplete(ctx context.Context, tenantID, username, nonceHex string, signature []byte, callerCertThumbprint string) (*ceremony.ShareClaimResult, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "share-claim-complete")
	if err != nil {
		return nil, err
	}
	result, err := tsvc.CompleteClaimShare(ctx, username, nonceHex, signature, callerCertThumbprint)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "share-claim-complete", Err: err}
	}
	s.logger.Info("tenant share envelope claimed", slog.String("tenant_id", tenantID), slog.String("username", username))
	return result, nil
}

// TenantBarrierQuorumBegin issues a quorum challenge on the tenant barrier.
func (s *TenantService) TenantBarrierQuorumBegin(ctx context.Context, tenantID string, op seal.QuorumOp, username, factor string) (*ceremony.QuorumChallenge, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "quorum-begin")
	if err != nil {
		return nil, err
	}
	// Any node serving the tenant answers, so its barrier is first brought up
	// to the statement the creator claimed (node parity).
	if err := s.deliverInit(ctx, tenantID); err != nil {
		return nil, err
	}
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "quorum-begin", Err: err}
	}
	ch, err := tsvc.BeginQuorum(ctx, tb.Barrier(), op, username, factor)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "quorum-begin", Err: err}
	}
	return ch, nil
}

// TenantBarrierQuorumSubmit counts one authenticated holder's share on the
// tenant barrier. Only the unseal-key domain exists for tenant barriers.
func (s *TenantService) TenantBarrierQuorumSubmit(ctx context.Context, tenantID string, sub *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
	if sub != nil {
		defer secure.Wipe(sub.Share)
	}
	// Scope and existence are checked before the request is looked at, so a
	// caller learns nothing about another tenant from a validation error.
	if _, err := s.holderAuthority(ctx, tenantID, "quorum-submit"); err != nil {
		return nil, err
	}
	if sub == nil || len(sub.Share) == 0 {
		return nil, ErrEmptyShare
	}
	if err := s.deliverInit(ctx, tenantID); err != nil {
		return nil, err
	}
	sub.Domain = seal.DomainUnseal
	out, err := s.registry.SubmitTenantHolderShare(ctx, tenantID, sub, func() error { return s.sealTenant(ctx, tenantID) })
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "quorum-submit", Err: err}
	}
	// An unseal quorum clears the tenant's cluster seal record, as
	// TenantBarrierUnseal does; if the clear cannot be written the barrier is
	// sealed again here.
	if out.Complete && out.Op == seal.OpUnseal {
		if err := s.clearClusterSeal(ctx, tenantID); err != nil {
			return nil, err
		}
	}
	if out.Complete {
		s.logger.Info("tenant barrier holder quorum complete",
			slog.String("tenant_id", tenantID), slog.String("op", string(out.Op)))
	}
	// Only the submission that completes an unseal quorum makes the barrier
	// usable, so only it runs the barrier-ready hook. It asks for one attempt
	// on the caller's context, as a Shamir barrier init does, and not the
	// bounded wait of TenantBarrierUnseal: a holder quorum unseals only the
	// node that served it, so the tenant's home group may not lead from here
	// or elect at all until holders have unsealed the other nodes, and
	// waiting would hold this reply for the completion's whole budget. A
	// pending admin stays for the next unseal, status read or leadership
	// gain to complete.
	if out.Complete && out.Op == seal.OpUnseal && s.barrierReady != nil {
		_ = s.barrierReady(ctx, tenantID, AdminCompletionOnce)
	}
	return out, nil
}

// TenantBarrierRekeyStart opens a rekey round on the tenant barrier.
func (s *TenantService) TenantBarrierRekeyStart(ctx context.Context, tenantID string, threshold int, policy seal.FactorPolicy) (*seal.QuorumRoundInfo, error) {
	tsvc, err := s.holderAuthority(ctx, tenantID, "rekey-start")
	if err != nil {
		return nil, err
	}
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "rekey-start", Err: err}
	}
	info, err := tsvc.StartRekey(ctx, tb.Barrier(), seal.RekeyParams{Threshold: threshold, Policy: policy})
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "rekey-start", Err: err}
	}
	return info, nil
}

// TenantBarrierOfficerRevoke revokes a tenant holder through a quorum-gated
// rekey that excludes them.
func (s *TenantService) TenantBarrierOfficerRevoke(ctx context.Context, tenantID, username string, threshold int) (*seal.QuorumRoundInfo, error) {
	if username == "" {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-revoke", Err: ceremony.ErrMissingUsername}
	}
	tsvc, err := s.holderAuthority(ctx, tenantID, "officer-revoke")
	if err != nil {
		return nil, err
	}
	tb, err := s.registry.GetTenant(tenantID)
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-revoke", Err: err}
	}
	info, err := tsvc.StartRekey(ctx, tb.Barrier(), seal.RekeyParams{Threshold: threshold, Remove: []string{username}})
	if err != nil {
		return nil, &BarrierError{TenantID: tenantID, Op: "officer-revoke", Err: err}
	}
	return info, nil
}
