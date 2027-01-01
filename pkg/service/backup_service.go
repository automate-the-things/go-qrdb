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

package service

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ---------------------------------------------------------------------------
// Backup types
// ---------------------------------------------------------------------------

// CompressionType identifies the compression algorithm for a backup.
type CompressionType string

const (
	CompressionNone   CompressionType = "none"
	CompressionZstd   CompressionType = "zstd"
	CompressionSnappy CompressionType = "snappy"
)

// EncryptionType identifies the encryption algorithm for a backup.
type EncryptionType string

const (
	// EncryptionNone writes the backup in plaintext. It is never applied
	// implicitly: a caller gets it only by naming it explicitly in
	// BackupOptions.Encryption, which CreateBackup logs at WARN and, when
	// an audit logger is configured, records in the compliance audit
	// trail -- a backup covering the system shard carries the cluster CA
	// and every tenant's login CA key material, so writing one in the
	// clear is a decision this package makes visible, never one it makes
	// quietly on a caller's behalf.
	EncryptionNone EncryptionType = "none"

	// EncryptionAES256 encrypts the backup with a fresh per-backup
	// AES-256-GCM data-encrypting key (DEK), itself wrapped under a
	// key-encrypting key (KEK) resolved through pkg/keywrap (see
	// BackupOptions.KeyProviderID / KeyRef). It is CreateBackup's default
	// when BackupOptions.Encryption is left empty -- see
	// BackupEncryptionRequiredError.
	EncryptionAES256 EncryptionType = "aes256"
)

// BackupStatus describes the current state of a backup.
type BackupStatus string

const (
	BackupStatusPending  BackupStatus = "pending"
	BackupStatusRunning  BackupStatus = "running"
	BackupStatusComplete BackupStatus = "complete"
	BackupStatusFailed   BackupStatus = "failed"
)

// BackupOptions contains parameters for creating a backup.
type BackupOptions struct {
	Destination string
	Compression CompressionType

	// Encryption selects the encryption algorithm. Left empty, CreateBackup
	// defaults it to EncryptionAES256 and then requires KeyRef: the
	// default is encrypted, not plaintext, and a caller that wants
	// plaintext must say EncryptionNone outright rather than get it by
	// omission. See BackupEncryptionRequiredError.
	Encryption EncryptionType

	// KeyProviderID names the registered keywrap.Provider to wrap this
	// backup's DEK with. Defaults to keywrap.SoftwareProviderID ("software")
	// when KeyRef is set and this is left empty.
	KeyProviderID string

	// KeyRef is the key reference the named provider resolves -- the bare
	// NAME of a key file inside the server's configured key directory
	// for the "software" provider, never a path, an HSM slot/handle or a
	// KMS key ARN for a hardware or cloud-KMS provider go-xkms registers.
	// Required whenever Encryption resolves to EncryptionAES256 (whether
	// defaulted or named explicitly): there is no inline raw-key escape
	// hatch -- every KEK is referenced through a provider, never passed as
	// bytes through this struct.
	KeyRef string

	Metadata map[string]string
	ShardIDs []uint64
}

// BackupInfo contains metadata about a backup.
type BackupInfo struct {
	ID          string
	Timestamp   time.Time
	Size        int64
	ShardCount  int
	Status      BackupStatus
	Checksum    string
	Destination string
	Compression CompressionType
	Encryption  EncryptionType

	// KeyProviderID is the keywrap.Provider that wrapped this backup's DEK.
	// Empty for an EncryptionNone backup. Never accompanied on this type by
	// the wrapped DEK, the key reference, or the envelope format version --
	// those live only in the backup's own persisted envelope (see
	// BackupEnvelope), read back internally by RestoreBackup/VerifyBackup.
	KeyProviderID string

	Metadata     map[string]string
	Duration     time.Duration
	ErrorMessage string
}

// BackupEnvelope carries a backup's envelope-encryption metadata: which
// KEK provider wrapped this backup's DEK, the key reference it was wrapped
// under, the wrapped DEK itself, and the envelope format version. It is
// never exposed on BackupInfo -- only BackupInfo.KeyProviderID is -- and is
// persisted alongside a backup's metadata and shard data wherever those
// already live: the in-memory registry, or the configured BackupSink. Read
// back only by RestoreBackup and VerifyBackup.
type BackupEnvelope struct {
	// FormatVersion is recorded, not inferred, so a future envelope format
	// change can still read an old backup correctly. Version 1 is AES-256-GCM
	// at both layers with AAD binding each shard to this backup's metadata
	// (see buildShardAAD).
	FormatVersion uint32

	// ProviderID is the keywrap.Provider that wrapped WrappedDEK. Resolved
	// through the registry at restore time -- a backup never chooses a
	// different provider than the one that wrapped its DEK.
	ProviderID string

	// KeyRef is the key reference ProviderID was asked to Wrap/Unwrap
	// under -- the bare NAME of a key file inside the server's
	// configured key directory for the software provider, never a
	// path. Restore may
	// override this with RestoreOptions.DecryptionKeyRef (e.g. the key
	// file moved, or restore runs on a different node), but defaults to
	// this stored value.
	KeyRef string

	// WrappedDEK is this backup's single per-backup data-encrypting key,
	// wrapped under the KEK ProviderID/KeyRef name. Never the DEK itself.
	WrappedDEK []byte

	// SealedManifest is this backup's authenticated manifest: FormatVersion,
	// Algorithm, ProviderID, KeyRef, BackupID, Destination, and the exact
	// sorted set of shard IDs with a SHA-256 digest of each shard's stored
	// (ciphertext) bytes, JSON-encoded and sealed with AES-256-GCM under
	// this backup's own DEK (never the KEK). RestoreBackup and
	// DecryptBackupShard authenticate and open it before touching any
	// shard: a tampered header field, a dropped shard, or a substituted
	// shard all fail this check closed (go-qrdb security review,
	// backup-encrypt-default #B3). Empty for an EncryptionNone backup,
	// which carries no envelope at all.
	SealedManifest []byte
}

// backupManifestShard records one shard's identity and content digest
// inside a backup's authenticated manifest.
type backupManifestShard struct {
	ShardID uint64 `json:"shard_id"`
	Digest  string `json:"digest"` // hex-encoded SHA-256 of the stored (ciphertext) bytes
}

// backupManifest is a backup's authenticated header, sealed under its own
// DEK (see BackupEnvelope.SealedManifest): the envelope format version and
// algorithm, which KEK provider and key reference wrapped the DEK, the
// backup's own identity, and the exact sorted set of shards with a
// per-shard digest. Verified before importing any shard on restore --
// authenticating this binds every one of these fields and the shard set
// together, so none of them can be changed independently of the others
// without the DEK (go-qrdb security review, backup-encrypt-default #B3).
type backupManifest struct {
	FormatVersion uint32                `json:"format_version"`
	Algorithm     string                `json:"algorithm"`
	ProviderID    string                `json:"provider_id"`
	KeyRef        string                `json:"key_ref"`
	BackupID      string                `json:"backup_id"`
	Destination   string                `json:"destination"`
	Shards        []backupManifestShard `json:"shards"` // sorted by ShardID

	// RunMode is the run mode the backup was taken in. An empty one is a
	// raft backup (see openManifest).
	RunMode BackupRunMode `json:"run_mode,omitempty"`
	// Units describes a standalone backup's artifacts, in artifact order.
	Units []backupManifestUnit `json:"units,omitempty"`
	// AuditOffset is the length of the audit trail at the capture's cut;
	// zero when the node had no trail.
	AuditOffset int64 `json:"audit_offset,omitempty"`
	// WholeNode records that Units is every unit the node held at the cut.
	WholeNode bool `json:"whole_node,omitempty"`
}

// backupManifestUnit names one unit of a standalone backup and the artifact
// that holds it.
type backupManifestUnit struct {
	Kind     BackupUnitKind `json:"kind"`
	TenantID string         `json:"tenant_id,omitempty"`
	// Databases are the unit's databases at the capture's cut.
	Databases []string `json:"databases,omitempty"`
	Artifact  uint64   `json:"artifact"`
	Digest    string   `json:"digest"` // hex-encoded SHA-256 of the stored (ciphertext) bytes
	// WrappedDEK is the wrapped data key a tenant's unit is sealed under.
	// It is empty for the system and audit units, which are sealed under
	// the backup's own key.
	WrappedDEK []byte `json:"wrapped_dek,omitempty"`
}

// manifestAlgorithm is the sole algorithm backupManifest.Algorithm ever
// records for format version 1: AES-256-GCM at both the DEK-wrap and
// shard-payload layers, matching envelopeFormatVersion's own doc comment.
const manifestAlgorithm = "aes-256-gcm"

// RestorePart names the part of a standalone backup a restore imports.
type RestorePart int

const (
	// RestorePartAll is the audit trail and every unit.
	RestorePartAll RestorePart = iota
	// RestorePartAudit is the audit trail only.
	RestorePartAudit
	// RestorePartSystem is the system unit only.
	RestorePartSystem
	// RestorePartTenants is every tenant's unit, and nothing else.
	RestorePartTenants
)

// RestoreOptions contains parameters for restoring a backup.
type RestoreOptions struct {
	BackupID      string
	TargetShards  []uint64
	ValidateFirst bool

	// Part limits a standalone node's restore to one part of the backup, for
	// a boot that can write each part only at its own point: the audit trail
	// before it is opened, the system unit once the node is unsealed, the
	// tenants once their stores exist. The zero value restores everything. A
	// raft node refuses any other value.
	Part RestorePart

	// Online marks a request that reached a serving node through a transport.
	// The transport sets it, never its caller: no wire format has a field for
	// it. A standalone node refuses such a restore with
	// *BackupFullRestoreOnlineError, since it can be restored only at boot,
	// before it serves. A raft node checks each shard instead.
	Online bool

	// DecryptionKeyRef overrides the key reference stored in the backup's
	// own envelope (BackupEnvelope.KeyRef) -- useful when restoring on a
	// different node, or after the key file has moved. Left empty, the
	// stored reference is used. The provider actually used to Unwrap is
	// always whichever one the backup was created under
	// (BackupEnvelope.ProviderID); this field never selects a different
	// provider than that.
	DecryptionKeyRef string

	// AllowPlaintext is the operator's explicit opt-in to restore a
	// backup whose STORED state is plaintext (BackupInfo.Encryption ==
	// EncryptionNone). Left false (the default), RestoreBackup refuses a
	// plaintext backup outright with *BackupPlaintextRestoreNotAllowedError,
	// before touching any shard -- it is never inferred from the backup's
	// own metadata, exactly like CreateBackup never infers plaintext from
	// an empty Encryption.
	//
	// This is the second half of the explicit-override discipline
	// CreateBackup's own Encryption field already holds, and it closes a
	// downgrade metadata-flipping alone cannot: an attacker who both
	// flips BackupInfo.Encryption to "none" AND deletes the backup's
	// envelope object (envelope/<id> in a durable sink) produces a backup
	// that checkEncryptionConsistency reads as a perfectly consistent
	// plaintext backup -- indistinguishable, by stored state alone, from
	// one that was genuinely created with Encryption: "none". Requiring a
	// caller to state AllowPlaintext explicitly on every restore of such a
	// backup means no plaintext restore ever proceeds on the strength of
	// stored metadata alone; a human (or an automation that has decided
	// to trust this specific backup) must say so on every call (go-qrdb
	// security review, backup-encrypt-default round 4).
	AllowPlaintext bool
}

// RestoreResult describes the outcome of a restore operation.
type RestoreResult struct {
	BackupID       string
	ShardsRestored int
	Duration       time.Duration
	Errors         []ShardError
}

// ShardError describes a per-shard error during backup or restore.
type ShardError struct {
	ShardID uint64
	Message string
}

// VerifyResult describes the outcome of a backup verification.
type VerifyResult struct {
	Valid            bool
	ChecksumMatch    bool
	ExpectedChecksum string
	ActualChecksum   string
	Errors           []string
}

// ---------------------------------------------------------------------------
// Snapshot provider interface
// ---------------------------------------------------------------------------

// ShardSnapshotProvider abstracts shard snapshot access for the backup
// service. This allows the backup service to iterate shard data without
// being tightly coupled to the Raft or storage layer.
type ShardSnapshotProvider interface {
	// AvailableShards returns the shard IDs available for backup.
	AvailableShards(ctx context.Context) ([]uint64, error)

	// SnapshotShard captures a point-in-time snapshot of the specified
	// shard and returns the raw data bytes.
	SnapshotShard(ctx context.Context, shardID uint64) ([]byte, error)

	// RestoreShard restores the specified shard from raw data bytes.
	RestoreShard(ctx context.Context, shardID uint64, data []byte) error
}

// ---------------------------------------------------------------------------
// Backup sink (durable repository)
// ---------------------------------------------------------------------------

// BackupSink is a durable repository for backups. When a BackupService is
// configured with a sink, backup shard data is persisted to (and restored from)
// the sink instead of being held in process memory — the sink is the source of
// truth and survives restarts. Implementations include an object-store-backed
// sink (see pkg/service/backupsink). When no sink is configured the service
// keeps backups in memory only (non-durable; suitable for tests).
type BackupSink interface {
	// Write persists a backup's metadata, shard data, and (for an
	// encrypted backup) its envelope. envelope is nil for an EncryptionNone
	// backup.
	Write(ctx context.Context, info BackupInfo, shards map[uint64][]byte, envelope *BackupEnvelope) error

	// ReadInfo returns a backup's metadata without loading its shard data.
	ReadInfo(ctx context.Context, id string) (*BackupInfo, error)

	// ReadShards loads a backup's shard data.
	ReadShards(ctx context.Context, id string) (map[uint64][]byte, error)

	// ReadEnvelope loads a backup's envelope metadata. Returns a nil
	// envelope (and a nil error) for an EncryptionNone backup, which
	// carries none.
	ReadEnvelope(ctx context.Context, id string) (*BackupEnvelope, error)

	// List returns metadata for all persisted backups.
	List(ctx context.Context) ([]BackupInfo, error)

	// Delete removes a persisted backup.
	Delete(ctx context.Context, id string) error
}

// ---------------------------------------------------------------------------
// BackupServicer interface
// ---------------------------------------------------------------------------

// BackupServicer defines backup and restore operations.
type BackupServicer interface {
	// CreateBackup initiates a new backup with the specified options.
	CreateBackup(ctx context.Context, opts BackupOptions) (*BackupInfo, error)

	// ListBackups returns metadata for all available backups.
	ListBackups(ctx context.Context) ([]BackupInfo, error)

	// GetBackup returns metadata for a specific backup by ID.
	GetBackup(ctx context.Context, id string) (*BackupInfo, error)

	// DeleteBackup removes a backup by ID.
	DeleteBackup(ctx context.Context, id string) error

	// RestoreBackup restores data from a backup.
	RestoreBackup(ctx context.Context, opts RestoreOptions) (*RestoreResult, error)

	// VerifyBackup reports whether a backup is intact: its checksum and,
	// for an encrypted backup, its authenticated manifest.
	VerifyBackup(ctx context.Context, id string) (*VerifyResult, error)
}

// ---------------------------------------------------------------------------
// BackupService implementation
// ---------------------------------------------------------------------------

// backupEntry stores backup metadata, data, and envelope together.
type backupEntry struct {
	info     BackupInfo
	shards   map[uint64][]byte
	envelope *BackupEnvelope
}

// BackupService implements BackupServicer using a ShardSnapshotProvider
// for shard data access and an in-memory backup registry.
type BackupService struct {
	provider ShardSnapshotProvider
	// units is set on a standalone node, which backs up named units and has
	// no shards; provider is then unused.
	units   StandaloneUnitProvider
	sink    BackupSink
	mu      sync.RWMutex
	backups map[string]*backupEntry
	idGen   func() string

	// keyWrap resolves the keywrap.Provider a backup's KeyProviderID names.
	// Defaults to keywrap.NewDefaultRegistry() (pre-populated with
	// "software") when no WithKeyWrapRegistry/WithKeyWrapProvider option is
	// applied, so the common case -- a bare key file name and nothing
	// else -- works with no composition required.
	keyWrap keywrap.Registry

	// keyWrapExtra is a single additional provider WithKeyWrapProvider
	// supplies, registered into keyWrap at construction time under its own
	// ProviderID.
	keyWrapExtra keywrap.Provider

	// audit is an optional compliance-grade audit logger. When set, a
	// backup created with encryption explicitly disabled (EncryptionNone),
	// or a restore of one, emits an audit event recording that choice, in
	// addition to the WARN log every such backup/restore gets regardless.
	// A nil logger disables emission. It is read via
	// auditLogger()/SetAuditLogger under mu so a composer can attach it
	// after construction, the same accommodation
	// pkg/credentials.CredentialService makes for the same reason (the
	// seal subsystem builds services before the compliance logger
	// exists).
	audit audit.AuditLogger

	// auditFailurePolicy is this node's audit failure posture
	// (auth.audit_failure_policy). The plaintext-override audit record is
	// GATING -- it is emitted after the backup/restore has its ID but
	// before any shard data is touched -- so under the zero value,
	// FailClosed, a record that cannot be written refuses the
	// backup/restore rather than let an unrecorded plaintext override
	// through silently, the same posture every other gated audit site in
	// this repository holds (go-qrdb#445).
	auditFailurePolicy audit.FailurePolicy

	// keyDir is the directory the built-in "software" key-wrap provider's
	// key files must live inside, confined via *os.Root
	// (keywrap.NewSoftwareProvider). Consulted lazily, the first time
	// "software" is resolved through the default registry -- never used
	// when a caller supplies its own registry via WithKeyWrapRegistry.
	keyDir string

	// softwareProviderMu guards softwareProvider/softwareProviderErr, the
	// default "software" provider's own lazily-constructed, CACHED
	// instance (and the *os.Root NewSoftwareProvider opens on it).
	// Without this cache, the default registry's factory
	// (registered in NewBackupService) called keywrap.NewSoftwareProvider
	// -- and therefore os.OpenRoot(s.keyDir) -- freshly on EVERY
	// CreateBackup/RestoreBackup/VerifyBackup/DecryptBackupShard that
	// resolves "software", leaking one open directory file descriptor
	// per call for the life of the process (confirmed by a probe: fd
	// count under /proc/self/fd grows linearly with backup count). The
	// *os.Root itself is safe for concurrent Open calls, so one instance
	// shared across every resolution -- exactly how NewDefaultRegistry's
	// own single construction already behaves -- is correct, not merely
	// faster.
	softwareProviderMu  sync.Mutex
	softwareProvider    *keywrap.SoftwareProvider
	softwareProviderErr error

	// platformGuard refuses a strict tenant's groups; mu guards it (see
	// SetPlatformBackupGuard).
	platformGuard *platformBackupGuard

	// bundleSigner signs a tenant export and bundleTrust holds the public
	// keys a tenant import accepts (WithTenantBundleSigning). Neither
	// changes after construction.
	bundleSigner *TenantBundleSigner
	bundleTrust  [][]byte
}

// Compile-time interface assertion.
var _ BackupServicer = (*BackupService)(nil)

// BackupServiceOption configures optional BackupService behavior.
type BackupServiceOption func(*BackupService)

// WithIDGenerator sets a custom ID generator for deterministic testing.
func WithIDGenerator(gen func() string) BackupServiceOption {
	return func(s *BackupService) {
		s.idGen = gen
	}
}

// WithBackupSink configures a durable backup repository. When set, shard data is
// persisted to the sink rather than held in process memory.
func WithBackupSink(sink BackupSink) BackupServiceOption {
	return func(s *BackupService) {
		s.sink = sink
	}
}

// WithStandaloneUnits makes the service back up a standalone node's units
// in place of a raft node's shards.
func WithStandaloneUnits(units StandaloneUnitProvider) BackupServiceOption {
	return func(s *BackupService) {
		s.units = units
	}
}

// WithAuditLogger attaches a compliance-grade audit logger so a backup
// created with encryption explicitly disabled leaves an audit trail record,
// in addition to its WARN log line. A nil logger disables emission, so the
// option is safe to apply unconditionally.
func WithAuditLogger(logger audit.AuditLogger) BackupServiceOption {
	return func(s *BackupService) {
		s.audit = logger
	}
}

// WithKeyWrapRegistry configures the keywrap.Registry used to resolve a
// backup's KeyProviderID, replacing the default (software-only) registry.
// go-xkms and other embedders use this to install a registry carrying
// hardware or cloud-KMS providers, the same With* composition shape
// seal.WithStrategyRegistry uses for sealing strategies.
func WithKeyWrapRegistry(r keywrap.Registry) BackupServiceOption {
	return func(s *BackupService) {
		s.keyWrap = r
	}
}

// WithKeyWrapProvider registers a single additional keywrap.Provider under
// its own ProviderID into the (default, software-only, unless
// WithKeyWrapRegistry was also applied) registry. The narrower sibling of
// WithKeyWrapRegistry for an embedder with exactly one extra provider and
// no registry of its own to supply.
func WithKeyWrapProvider(p keywrap.Provider) BackupServiceOption {
	return func(s *BackupService) {
		s.keyWrapExtra = p
	}
}

// WithAuditFailurePolicy sets this node's audit failure posture for the
// plaintext-override audit record (see the field's own doc comment).
// Defaults to the zero value, audit.FailClosed, when never applied.
func WithAuditFailurePolicy(p audit.FailurePolicy) BackupServiceOption {
	return func(s *BackupService) {
		s.auditFailurePolicy = p
	}
}

// WithKeyDir configures the directory the built-in "software" key-wrap
// provider's key files must live inside (see the field's own doc
// comment). Only consulted when no WithKeyWrapRegistry/WithKeyWrapProvider
// option supplies a registry of the caller's own.
func WithKeyDir(dir string) BackupServiceOption {
	return func(s *BackupService) {
		s.keyDir = dir
	}
}

// SetAuditLogger attaches (or replaces) the compliance audit logger after
// construction. It exists for wiring paths where the service is built
// before the daemon's compliance logger is available. A nil logger
// disables emission. Safe to call once during boot before the service
// handles requests.
func (s *BackupService) SetAuditLogger(logger audit.AuditLogger) {
	s.mu.Lock()
	s.audit = logger
	s.mu.Unlock()
}

// SetAuditFailurePolicy installs this node's audit failure posture after
// construction, mirroring SetAuditLogger for the same boot-ordering
// reason.
func (s *BackupService) SetAuditFailurePolicy(p audit.FailurePolicy) {
	s.mu.Lock()
	s.auditFailurePolicy = p
	s.mu.Unlock()
}

// auditLogger returns the configured audit logger under mu.
func (s *BackupService) auditLogger() audit.AuditLogger {
	s.mu.RLock()
	l := s.audit
	s.mu.RUnlock()
	return l
}

// auditFailurePolicyValue returns the configured audit failure policy
// under mu.
func (s *BackupService) auditFailurePolicyValue() audit.FailurePolicy {
	s.mu.RLock()
	p := s.auditFailurePolicy
	s.mu.RUnlock()
	return p
}

// plaintextAuditEvent builds the AuditEvent shape both
// auditPlaintextGate and auditPlaintextSettle emit for a plaintext
// backup/restore of id, differing only in Outcome.
func plaintextAuditEvent(ctx context.Context, id, destination, action, outcome string) audit.AuditEvent {
	var actor, tenantID string
	if identity := auth.IdentityFromContext(ctx); identity != nil {
		actor = identity.Subject
		tenantID = identity.TenantID
	}
	return audit.AuditEvent{
		Actor:    actor,
		TenantID: tenantID,
		Resource: "backup:" + id,
		Action:   action,
		Outcome:  outcome,
		Attributes: map[string]any{
			"encryption":  string(EncryptionNone),
			"plaintext":   true,
			"destination": destination,
		},
	}
}

// auditPlaintextGate logs, at WARN, that a backup with id is ABOUT to be
// created or restored with encryption explicitly disabled, and records a
// GATING record (audit.OutcomePermitted) on the compliance audit trail --
// it is called only for an EXPLICIT EncryptionNone (the default
// BackupOptions.Encryption, left empty, never reaches here, because
// CreateBackup refuses it before any backup starts --
// BackupEncryptionRequiredError -- unless a key was also supplied, in
// which case it is encrypted, not plaintext), and it runs AFTER the
// backup/restore has its id (so the audit record names it) but BEFORE any
// shard data is captured or imported. Under this node's configured audit
// failure policy (the zero value, FailClosed, refuses), a record that
// cannot be written fails the backup/restore closed rather than let an
// unrecorded plaintext override through, matching every other gated audit
// site in this repository (go-qrdb#445).
//
// It names the operation's PERMISSION, not its result: the record's own
// Outcome is OutcomePermitted, never OutcomeSuccess, because at the point
// this runs the backup/restore has not happened yet and may still fail.
// The actual outcome -- success or failure -- is recorded afterward by
// auditPlaintextSettle, the same gate/settle shape
// pkg/ceremony/holder_audit.go's gate/settle holds for the identical reason
// (go-qrdb security review, backup-encrypt-default #B5: a prior version of
// this function recorded OutcomeSuccess here, before the backup ran at
// all). action is "backup.create" or "backup.restore".
func (s *BackupService) auditPlaintextGate(ctx context.Context, id, destination, action string) error {
	slog.WarnContext(ctx, "service: backup "+action+" with encryption explicitly disabled; the backup is plaintext, and one covering the system shard carries the cluster CA and every tenant's login CA key material in the clear",
		"backup_id", id, "destination", destination)

	ev := plaintextAuditEvent(ctx, id, destination, action, audit.OutcomePermitted)
	return audit.EmitGated(ctx, s.auditLogger(), "backup", s.auditFailurePolicyValue(), ev)
}

// auditPlaintextSettle records the REAL outcome of a plaintext backup or
// restore previously admitted by auditPlaintextGate: audit.OutcomeSuccess
// when opErr is nil and importFailureReason is empty, else a failure
// outcome carrying a fixed reason token (plaintextAuditReason, or
// importFailureReason verbatim) -- never opErr's own free text, which may
// originate outside this package. It is POST-HOC (audit.EmitBestEffort):
// the operation has already happened by the time this runs, so there is
// nothing left to refuse, and a sink that refuses this record is counted
// and logged, never returned as the operation's own failure -- the
// identical posture pkg/ceremony/holder_audit.go's settle holds. Called
// only when auditPlaintextGate itself succeeded; a gate refusal already
// returned before any work started, so there is no operation to settle.
func (s *BackupService) auditPlaintextSettle(ctx context.Context, id, destination, action string, opErr error, importFailureReason string) {
	outcome := audit.OutcomeSuccess
	switch {
	case opErr != nil:
		outcome = audit.OutcomeFailure + ":" + plaintextAuditReason(opErr)
	case importFailureReason != "":
		// RestoreBackup returns (result, nil) even when one or more
		// target shards failed to import operationally (result.Errors
		// non-empty): resultErr alone is nil, but the restore did not
		// fully succeed, and a record saying OutcomeSuccess for that is
		// exactly the gap this catches (go-qrdb security review,
		// backup-encrypt-default round 4, B5 online). The caller picks
		// "partial-import-failure" (some shards restored) or
		// "total-import-failure" (zero did) -- the two are not the same
		// failure to someone reading the audit trail afterward: a
		// restore that imported nothing left the target shard
		// untouched, while a partial one left it with some, but not
		// all, of the backup's data.
		outcome = audit.OutcomeFailure + ":" + importFailureReason
	}
	ev := plaintextAuditEvent(ctx, id, destination, action, outcome)
	audit.EmitBestEffort(ctx, s.auditLogger(), "backup", ev)
}

// GatePlaintextRestore is auditPlaintextGate exported for action
// "backup.restore", for a caller OUTSIDE this package whose own restore
// sequence must bracket more than DecryptBackupShard's single decrypt
// step. cmd/qrdbd's offline, boot-time disaster-recovery restore
// (restoreShardFromBackup) is the one caller: its sequence is decrypt,
// bootstrap, stop, import, restart, and the gate/settle pair must
// bracket all of it, not only the decrypt -- see DecryptBackupShard's own
// doc comment for why that method itself emits no audit record anymore.
// Returns the same *audit.GateError DecryptBackupShard's own refusal
// would have, under this node's configured audit failure policy.
func (s *BackupService) GatePlaintextRestore(ctx context.Context, id, destination string) error {
	return s.auditPlaintextGate(ctx, id, destination, "backup.restore")
}

// SettlePlaintextRestore is auditPlaintextSettle exported for action
// "backup.restore", the counterpart to GatePlaintextRestore: call once,
// after the WHOLE bracketed sequence has run, with that sequence's own
// final error (nil on success). Post-hoc (best-effort) like every other
// settle call in this package -- see auditPlaintextSettle's own doc
// comment.
func (s *BackupService) SettlePlaintextRestore(ctx context.Context, id, destination string, opErr error) {
	s.auditPlaintextSettle(ctx, id, destination, "backup.restore", opErr, "")
}

// plaintextAuditReason renders err as a FIXED reason token for the
// compliance trail -- never err's own Error() text, which may originate
// outside this package (a storage backend, the underlying Raft host) and
// must not ride into a hash-chained, tenant-readable trail verbatim, the
// same discipline pkg/ceremony/holder_audit.go's holderReason holds.
func plaintextAuditReason(err error) string {
	switch {
	case errors.As(err, new(*BackupCreateError)):
		return "create-failed"
	case errors.As(err, new(*BackupRestoreError)):
		return "restore-failed"
	case errors.As(err, new(*BackupVerificationFailedError)):
		return "verification-failed"
	case errors.As(err, new(*BackupShardNotFoundError)):
		return "shard-not-found"
	case errors.As(err, new(*BackupChecksumMismatchError)):
		return "checksum-mismatch"
	case errors.As(err, new(*BackupMetadataMismatchError)):
		return "metadata-mismatch"
	default:
		return "operation-failed"
	}
}

// NewBackupService creates a new BackupService backed by the given
// shard snapshot provider. Returns an error when WithKeyWrapProvider names
// a provider ID already present in the registry it is being installed
// into (the caller's own WithKeyWrapRegistry, or the default) --
// previously discarded, silently leaving the earlier registration in
// place (go-qrdb security review, backup-encrypt-default #B6).
func NewBackupService(provider ShardSnapshotProvider, opts ...BackupServiceOption) (BackupServicer, error) {
	s := &BackupService{
		provider: provider,
		backups:  make(map[string]*backupEntry),
		idGen:    func() string { return uuid.New().String() },
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.keyWrap == nil {
		// The "software" provider is resolved LAZILY, reading s.keyDir at
		// Lookup time rather than at construction: WithKeyDir and the
		// option loop above have already run by the time this closure is
		// built, but reading s.keyDir here (rather than capturing its
		// value now) keeps the one obvious extension point open for a
		// future SetKeyDir, exactly as audit/auditFailurePolicy already
		// work.
		s.keyWrap = keywrap.NewRegistry()
		_ = s.keyWrap.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
			return s.resolveSoftwareProvider()
		})
	}
	if s.keyWrapExtra != nil {
		if err := s.keyWrap.Register(s.keyWrapExtra.ProviderID(), func() (keywrap.Provider, error) {
			return s.keyWrapExtra, nil
		}); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// validCompressions is the set of valid compression types.
var validCompressions = map[CompressionType]struct{}{
	CompressionNone:   {},
	CompressionZstd:   {},
	CompressionSnappy: {},
}

// validEncryptions is the set of valid encryption types.
var validEncryptions = map[EncryptionType]struct{}{
	EncryptionNone:   {},
	EncryptionAES256: {},
}

// envelopeFormatVersion is the current BackupEnvelope format: AES-256-GCM
// at both the DEK-wrap and shard-payload layers, with AAD binding each
// shard to this backup's own metadata (buildShardAAD).
const envelopeFormatVersion uint32 = 1

// dekLength is the size, in bytes, of every backup's fresh per-backup
// data-encrypting key.
const dekLength = 32

// keyWrapRegistry returns the configured keywrap.Registry.
func (s *BackupService) keyWrapRegistry() keywrap.Registry {
	return s.keyWrap
}

// resolveSoftwareProvider returns this service's single, cached
// keywrap.SoftwareProvider, constructing it (and the *os.Root it opens on
// s.keyDir) on first use and reusing it for every subsequent resolution of
// "software" through the default registry -- see softwareProvider's own
// doc comment for why a fresh construction per call was a file-descriptor
// leak. The error from that first, one-time construction is cached and
// replayed too: a missing/unopenable key directory does not become
// openable between calls within the same process, so there is nothing to
// gain by retrying os.OpenRoot on every subsequent CreateBackup/
// RestoreBackup, and caching the error keeps this function's behavior
// (and its cost) identical on every call, success or failure.
func (s *BackupService) resolveSoftwareProvider() (keywrap.Provider, error) {
	s.softwareProviderMu.Lock()
	defer s.softwareProviderMu.Unlock()
	if s.softwareProvider != nil || s.softwareProviderErr != nil {
		return s.softwareProvider, s.softwareProviderErr
	}
	if s.keyDir == "" {
		s.softwareProviderErr = &BackupKeyDirNotConfiguredError{}
		return nil, s.softwareProviderErr
	}
	provider, err := keywrap.NewSoftwareProvider(s.keyDir)
	if err != nil {
		s.softwareProviderErr = err
		return nil, err
	}
	s.softwareProvider = provider
	return provider, nil
}

// Close releases this service's cached "software" key-wrap provider (and
// the *os.Root resolveSoftwareProvider opened on s.keyDir), when one was
// ever constructed. Safe to call on a service that never resolved
// "software" (a no-op) and safe to call more than once. Callers that
// construct a BackupService and later discard it -- cmd/qrdbd's offline
// restore path, and any composer whose Node.Stop runs registered closers
// -- should call this during shutdown so the confined key directory's
// *os.Root does not outlive the service holding it.
func (s *BackupService) Close() error {
	s.softwareProviderMu.Lock()
	provider := s.softwareProvider
	s.softwareProvider = nil
	s.softwareProviderMu.Unlock()
	if provider == nil {
		return nil
	}
	return provider.Close()
}

// buildShardAAD derives the additional authenticated data AES-256-GCM
// binds a shard's ciphertext to: this backup's ID, destination, the
// specific shard ID this piece belongs to, and the envelope format
// version. Each field is length-prefixed so no ambiguity is possible
// across field boundaries. Recomputed identically at restore time from the
// backup's own trusted metadata -- never read back from the (until
// authenticated) stored artifact itself -- so a shard swapped in from a
// different backup, or between two shards of the same backup, fails
// authentication on Open rather than decrypting into the wrong place
// silently.
func buildShardAAD(backupID, destination string, shardID uint64, formatVersion uint32) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(backupID))
	writeLenPrefixed(&buf, []byte(destination))
	var shardIDBuf [8]byte
	binary.BigEndian.PutUint64(shardIDBuf[:], shardID)
	writeLenPrefixed(&buf, shardIDBuf[:])
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], formatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	return buf.Bytes()
}

// writeLenPrefixed appends a 4-byte big-endian length prefix followed by
// data to buf.
func writeLenPrefixed(buf *bytes.Buffer, data []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	buf.Write(lenBuf[:])
	buf.Write(data)
}

// maxLenPrefixedField is the longest field writeLenPrefixed's 4-byte prefix
// can frame. A variable, so a test can lower it.
var maxLenPrefixedField uint64 = math.MaxUint32

// LenPrefixedFieldTooLargeError refuses to frame a field whose length its
// 4-byte prefix cannot hold.
type LenPrefixedFieldTooLargeError struct {
	Field string
	Size  uint64
}

func (e *LenPrefixedFieldTooLargeError) Error() string {
	return "service: " + e.Field + " is " + strconv.FormatUint(e.Size, 10) + " bytes, over the " +
		strconv.FormatUint(maxLenPrefixedField, 10) + "-byte field limit"
}

// lenPrefixedFits refuses a field writeLenPrefixed would frame with a
// truncated length.
func lenPrefixedFits(field string, data []byte) error {
	if size := uint64(len(data)); size > maxLenPrefixedField {
		return &LenPrefixedFieldTooLargeError{Field: field, Size: size}
	}
	return nil
}

// newShardGCM constructs an AES-256-GCM cipher.AEAD over dek.
func newShardGCM(dek []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// encryptShard seals plaintext under gcm, binding it to aad, and returns a
// fresh 12-byte nonce prepended to the ciphertext.
// encryptShard seals plaintext under gcm (cipher.NewGCMWithRandomNonce),
// which samples its own 96-bit nonce and prepends it to the ciphertext --
// SP 800-38D requires the module to own IV generation.
func encryptShard(gcm cipher.AEAD, aad, plaintext []byte) ([]byte, error) {
	return gcm.Seal(nil, nil, plaintext, aad), nil // #nosec G407 -- the AEAD is NewGCMWithRandomNonce (newShardGCM), which draws a fresh random nonce per Seal and prepends it; the nil nonce argument is required, a non-nil one panics
}

// decryptShard splits stored into its nonce and ciphertext and opens it
// under gcm, checking aad. Returns *BackupShardIntegrityError on a
// too-short payload or an authentication failure -- never distinguished
// from each other in what is returned, and deliberately a DIFFERENT type
// from keywrap.UnwrapFailedError: a shard's own ciphertext failing
// authentication has nothing to do with the KEK or the wrapped DEK, and
// reporting it as "wrong key-encrypting key" was misleading (go-qrdb
// security review, backup-encrypt-default).
// decryptShard opens stored (the nonce-prepended ciphertext exactly what
// encryptShard returned) under gcm. The nonce argument to Open must be
// empty: the AEAD reads its own nonce back off the front of stored,
// including the short-input check that shardNonceLength used to do by
// hand.
func decryptShard(gcm cipher.AEAD, aad, stored []byte) ([]byte, error) {
	plaintext, err := gcm.Open(nil, nil, stored, aad)
	if err != nil {
		return nil, &BackupShardIntegrityError{}
	}
	return plaintext, nil
}

// shardDigest returns the hex-encoded SHA-256 digest of a shard's stored
// (ciphertext, for an encrypted backup) bytes, as recorded in and verified
// against the backup's authenticated manifest.
func shardDigest(stored []byte) string {
	sum := sha256.Sum256(stored)
	return hex.EncodeToString(sum[:])
}

// buildManifestAAD derives the additional authenticated data the backup's
// manifest is sealed under: a domain-separation label (so a manifest
// ciphertext can never be mistaken for a shard ciphertext or vice versa),
// the backup's ID, its destination, and the envelope format version.
// Recomputed identically at restore time from the backup's own trusted
// metadata, exactly like buildShardAAD.
func buildManifestAAD(backupID, destination string, formatVersion uint32) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-backup-manifest"))
	writeLenPrefixed(&buf, []byte(backupID))
	writeLenPrefixed(&buf, []byte(destination))
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], formatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	return buf.Bytes()
}

// sealManifest JSON-encodes manifest and seals it with AES-256-GCM under
// gcm (the backup's own DEK), binding it to aad, returning a fresh nonce
// prepended to the ciphertext -- the same shape encryptShard returns.
func sealManifest(gcm cipher.AEAD, manifest *backupManifest, aad []byte) ([]byte, error) {
	plain, err := json.Marshal(manifest)
	if err != nil {
		return nil, err
	}
	return encryptShard(gcm, aad, plain)
}

// openManifest authenticates and decodes a backup's sealed manifest under
// gcm, checking aad. Returns *BackupManifestInvalidError -- carrying no
// further detail, for the same reason every other decryption failure in
// this package does not distinguish "wrong key" from "tampered" -- on
// authentication failure or malformed JSON.
func openManifest(gcm cipher.AEAD, sealed, aad []byte, backupID string) (*backupManifest, error) {
	plain, err := decryptShard(gcm, aad, sealed)
	if err != nil {
		return nil, &BackupManifestInvalidError{BackupID: backupID}
	}
	var manifest backupManifest
	if err := json.Unmarshal(plain, &manifest); err != nil {
		return nil, &BackupManifestInvalidError{BackupID: backupID}
	}
	if manifest.RunMode == "" {
		// Only a raft node wrote manifests without a run mode.
		manifest.RunMode = BackupRunModeRaft
	}
	return &manifest, nil
}

// requireRaftManifest refuses a manifest whose backup was not taken in raft
// mode: its artifacts are units, not shard snapshots.
func requireRaftManifest(manifest *backupManifest) error {
	if manifest.RunMode != BackupRunModeRaft {
		return &BackupRunModeMismatchError{BackupID: manifest.BackupID, BackupMode: manifest.RunMode, NodeMode: BackupRunModeRaft}
	}
	return nil
}

// buildManifestShards returns the sorted shard-digest list a backup's
// manifest records, one entry per shard in shardIDs (already sorted by
// the caller), each digest covering that shard's STORED bytes in
// shardData.
func buildManifestShards(shardIDs []uint64, shardData map[uint64][]byte) []backupManifestShard {
	shards := make([]backupManifestShard, len(shardIDs))
	for i, id := range shardIDs {
		shards[i] = backupManifestShard{ShardID: id, Digest: shardDigest(shardData[id])}
	}
	return shards
}

// envelopeSetup is the result of preparing an encrypted backup's envelope
// before any shard is captured: a ready AEAD cipher to seal each shard's
// payload, and everything needed to persist the envelope once capture
// succeeds.
type envelopeSetup struct {
	gcm        cipher.AEAD
	providerID string
	keyRef     string
	wrappedDEK []byte
}

// wrapKeyWrapLookupError renders a keywrap.Lookup failure for a caller:
// *BackupKeyDirNotConfiguredError -- a SERVER-side capability gap (no
// --backup-key-dir/WithKeyDir ever configured), never a caller-supplied
// value the request could fix -- is returned AS ITSELF, not wrapped,
// so it classifies (pkg/api/errclass) and renders as the distinct,
// Unimplemented condition it actually is, rather than collapsing into
// *BackupDecryptionFailedError's InvalidArgument (a wrong key or an
// unregistered provider ID, both caller-supplied-value problems).
// Every other Lookup failure (an unregistered provider ID, or the
// software provider's own KeyDirectoryError) wraps in
// *BackupDecryptionFailedError exactly as before.
func wrapKeyWrapLookupError(err error, backupID string) error {
	var noDir *BackupKeyDirNotConfiguredError
	if errors.As(err, &noDir) {
		return noDir
	}
	return &BackupDecryptionFailedError{BackupID: backupID, Err: err}
}

// prepareEnvelope resolves opts' key-wrap provider, generates a fresh DEK,
// and wraps it, returning a ready envelopeSetup. Called before any shard is
// captured, so a bad key reference or an unregistered provider is refused
// up front rather than after work has been done.
func (s *BackupService) prepareEnvelope(ctx context.Context, opts BackupOptions) (*envelopeSetup, error) {
	providerID := opts.KeyProviderID
	if providerID == "" {
		providerID = keywrap.SoftwareProviderID
	}

	provider, err := keywrap.Lookup(s.keyWrapRegistry(), providerID)
	if err != nil {
		return nil, wrapKeyWrapLookupError(err, "")
	}

	dek := make([]byte, dekLength)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	defer secure.Wipe(dek)

	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupCreateError{Err: err}
	}

	wrappedDEK, err := provider.Wrap(ctx, opts.KeyRef, dek)
	if err != nil {
		return nil, &BackupDecryptionFailedError{Err: err}
	}

	return &envelopeSetup{
		gcm:        gcm,
		providerID: providerID,
		keyRef:     opts.KeyRef,
		wrappedDEK: wrappedDEK,
	}, nil
}

// CreateBackup creates a new backup by iterating shard snapshots.
func (s *BackupService) CreateBackup(ctx context.Context, opts BackupOptions) (result *BackupInfo, resultErr error) {
	if opts.Destination == "" {
		return nil, &BackupEmptyDestinationError{}
	}

	compression := opts.Compression
	if compression == "" {
		compression = CompressionNone
	}
	if _, ok := validCompressions[compression]; !ok {
		return nil, &BackupInvalidCompressionError{Compression: string(compression)}
	}

	if s.units != nil {
		return s.createStandaloneBackup(ctx, opts, compression)
	}

	// A caller that names neither an encryption choice nor a key gets
	// refused, not a silently-minted key and not silent plaintext: the
	// default below is EncryptionAES256, so the very next check (missing
	// key) fires for it exactly as it would for an explicit "aes256" with
	// no key -- except the error names BOTH ways out (supply a key, or
	// say "none" outright), because this caller never asked for
	// encryption at all and needs telling that it is the default now.
	defaulted := opts.Encryption == ""
	encryption := opts.Encryption
	if defaulted {
		encryption = EncryptionAES256
	}
	if _, ok := validEncryptions[encryption]; !ok {
		return nil, &BackupInvalidEncryptionError{Encryption: string(encryption)}
	}

	if encryption != EncryptionNone && opts.KeyRef == "" {
		if defaulted {
			return nil, &BackupEncryptionRequiredError{}
		}
		return nil, &BackupEncryptionKeyRequiredError{}
	}

	if err := s.checkPlatformShards(ctx, opts.ShardIDs); err != nil {
		return nil, err
	}

	start := time.Now()
	id := s.idGen()

	// The plaintext-override audit record is a GATING record, emitted
	// with the backup's own id, after validation but strictly before any
	// shard is touched -- under this node's configured audit failure
	// policy, a record that cannot be written refuses the backup rather
	// than let an unrecorded plaintext override through. The REAL
	// outcome (success or failure) is recorded separately, by the
	// deferred auditPlaintextSettle below, once the backup has actually
	// run (go-qrdb security review, backup-encrypt-default #B5).
	if encryption == EncryptionNone {
		if err := s.auditPlaintextGate(ctx, id, opts.Destination, "backup.create"); err != nil {
			return nil, err
		}
		defer func() {
			s.auditPlaintextSettle(ctx, id, opts.Destination, "backup.create", resultErr, "")
		}()
	}

	// Resolve the key-wrap provider and wrap a fresh DEK BEFORE touching
	// any shard: a bad key reference or an unregistered provider is
	// refused up front, matching the "refused before any shard is
	// captured" invariant.
	var envSetup *envelopeSetup
	if encryption != EncryptionNone {
		var err error
		envSetup, err = s.prepareEnvelope(ctx, opts)
		if err != nil {
			return nil, err
		}
	}

	info := BackupInfo{
		ID:          id,
		Timestamp:   start,
		Status:      BackupStatusRunning,
		Destination: opts.Destination,
		Compression: compression,
		Encryption:  encryption,
		Metadata:    opts.Metadata,
	}
	if envSetup != nil {
		info.KeyProviderID = envSetup.providerID
	}

	// Determine which shards to back up.
	shardIDs := opts.ShardIDs
	if len(shardIDs) == 0 {
		available, err := s.provider.AvailableShards(ctx)
		if err == nil {
			available, err = s.platformShards(ctx, available)
		}
		if err != nil {
			info.Status = BackupStatusFailed
			info.ErrorMessage = err.Error()
			info.Duration = time.Since(start)
			s.storeBackup(id, &backupEntry{info: info})
			return &info, &BackupCreateError{Err: err}
		}
		shardIDs = available
	}

	// Sort shard IDs for deterministic checksum computation.
	sort.Slice(shardIDs, func(i, j int) bool { return shardIDs[i] < shardIDs[j] })

	// Capture shard snapshots, encrypting each one under the backup's DEK
	// when encryption applies. The checksum covers exactly what is
	// stored -- ciphertext for an encrypted backup, plaintext for "none"
	// -- consistent with the checksum being an integrity (not
	// authenticity) property: Verify never needs key material.
	shardData := make(map[uint64][]byte, len(shardIDs))
	var totalSize int64
	hasher := sha256.New()

	for _, shardID := range shardIDs {
		if err := ctx.Err(); err != nil {
			info.Status = BackupStatusFailed
			info.ErrorMessage = err.Error()
			info.Duration = time.Since(start)
			s.storeBackup(id, &backupEntry{info: info})
			return &info, &BackupCreateError{Err: err}
		}

		data, err := s.provider.SnapshotShard(ctx, shardID)
		if err != nil {
			info.Status = BackupStatusFailed
			info.ErrorMessage = err.Error()
			info.Duration = time.Since(start)
			s.storeBackup(id, &backupEntry{info: info})
			return &info, &BackupCreateError{Err: err}
		}

		stored := data
		if envSetup != nil {
			aad := buildShardAAD(id, opts.Destination, shardID, envelopeFormatVersion)
			ciphertext, encErr := encryptShard(envSetup.gcm, aad, data)
			if encErr != nil {
				info.Status = BackupStatusFailed
				info.ErrorMessage = encErr.Error()
				info.Duration = time.Since(start)
				s.storeBackup(id, &backupEntry{info: info})
				return &info, &BackupCreateError{Err: encErr}
			}
			stored = ciphertext
		}

		shardData[shardID] = stored
		totalSize += int64(len(stored))
		// hasher.Write never returns an error per the hash.Hash contract.
		_, _ = hasher.Write(stored)
	}

	info.Size = totalSize
	info.ShardCount = len(shardData)
	info.Checksum = hex.EncodeToString(hasher.Sum(nil))
	info.Status = BackupStatusComplete
	info.Duration = time.Since(start)

	var envelope *BackupEnvelope
	if envSetup != nil {
		manifest := &backupManifest{
			FormatVersion: envelopeFormatVersion,
			Algorithm:     manifestAlgorithm,
			ProviderID:    envSetup.providerID,
			KeyRef:        envSetup.keyRef,
			BackupID:      id,
			Destination:   opts.Destination,
			Shards:        buildManifestShards(shardIDs, shardData),
			RunMode:       BackupRunModeRaft,
		}
		manifestAAD := buildManifestAAD(id, opts.Destination, envelopeFormatVersion)
		sealedManifest, sealErr := sealManifest(envSetup.gcm, manifest, manifestAAD)
		if sealErr != nil {
			info.Status = BackupStatusFailed
			info.ErrorMessage = sealErr.Error()
			info.Duration = time.Since(start)
			s.storeBackup(id, &backupEntry{info: info})
			return &info, &BackupCreateError{Err: sealErr}
		}
		envelope = &BackupEnvelope{
			FormatVersion:  envelopeFormatVersion,
			ProviderID:     envSetup.providerID,
			KeyRef:         envSetup.keyRef,
			WrappedDEK:     envSetup.wrappedDEK,
			SealedManifest: sealedManifest,
		}
	}

	// With a durable sink, persist shard data to the repository and keep only
	// metadata resident — the dataset is never pinned in process memory.
	if s.sink != nil {
		if err := s.sink.Write(ctx, info, shardData, envelope); err != nil {
			info.Status = BackupStatusFailed
			info.ErrorMessage = err.Error()
			info.Duration = time.Since(start)
			s.storeBackup(id, &backupEntry{info: info})
			return &info, &BackupCreateError{Err: err}
		}
		s.storeBackup(id, &backupEntry{info: info})
		return &info, nil
	}

	s.storeBackup(id, &backupEntry{info: info, shards: shardData, envelope: envelope})
	return &info, nil
}

// loadEntry returns a backup entry with its shard data (and envelope, when
// encrypted) populated. When the in-memory entry holds metadata only
// (sink-backed mode), the shard data and envelope are read from the sink on
// demand.
func (s *BackupService) loadEntry(ctx context.Context, id string) (*backupEntry, error) {
	s.mu.RLock()
	entry, ok := s.backups[id]
	s.mu.RUnlock()

	if ok && entry.shards != nil {
		return entry, nil
	}
	if s.sink == nil {
		if !ok {
			return nil, &BackupNotFoundError{ID: id}
		}
		return entry, nil
	}

	// The metadata is read back too, also by the service that wrote it: what
	// is verified and restored is what any other service finds in the sink.
	stored, err := s.sink.ReadInfo(ctx, id)
	if err != nil {
		return nil, err
	}
	info := *stored
	// Everything after this names the backup by info.ID, so a record copied
	// over another backup's would be opened as the backup it came from.
	if info.ID != id {
		return nil, &BackupMetadataMismatchError{BackupID: id, recorded: strconv.Quote(info.ID)}
	}
	shards, err := s.sink.ReadShards(ctx, id)
	if err != nil {
		return nil, err
	}
	// The envelope is ALWAYS read back, regardless of what info.Encryption
	// claims: a sink is attacker-editable storage, and a meta record
	// flipped to "none" while the original envelope object is left in
	// place is exactly the downgrade checkEncryptionConsistency exists to
	// catch (go-qrdb security review, backup-encrypt-default #B2). Reading
	// it conditionally on info.Encryption let that edit mask its own
	// envelope from ever being loaded, so checkEncryptionConsistency saw a
	// nil envelope and a "none" claim -- a shape it reads as consistent --
	// every time, on every FRESH service (a restart, or qrdbd's offline
	// restore), never only the in-memory, same-process case. ReadEnvelope
	// already returns a nil envelope and a nil error for a backup that
	// genuinely carries none (see its own doc comment); refusing here when
	// one claims "none" but an envelope exists anyway catches the
	// downgrade even for a caller (VerifyBackup) that never calls
	// checkEncryptionConsistency itself.
	envelope, err := s.sink.ReadEnvelope(ctx, id)
	if err != nil {
		return nil, err
	}
	if info.Encryption == EncryptionNone && envelope != nil {
		return nil, &BackupMetadataMismatchError{BackupID: id}
	}
	return &backupEntry{info: info, shards: shards, envelope: envelope}, nil
}

// ListBackups returns metadata for all available backups sorted by
// timestamp descending (newest first). A failed attempt is listed too: by the
// service that made it, since a failed attempt is not written to the sink.
func (s *BackupService) ListBackups(ctx context.Context) ([]BackupInfo, error) {
	if s.sink != nil {
		return s.listWithFailed(ctx)
	}
	s.mu.RLock()
	result := make([]BackupInfo, 0, len(s.backups))
	for _, entry := range s.backups {
		result = append(result, entry.info)
	}
	s.mu.RUnlock()

	sort.Slice(result, func(i, j int) bool {
		return result[i].Timestamp.After(result[j].Timestamp)
	})
	return result, nil
}

// listWithFailed lists the sink's backups and the failed attempts this
// service records, newest first. A failed attempt stands in for whatever its
// unfinished write left in the sink, as it does in GetBackup.
func (s *BackupService) listWithFailed(ctx context.Context) ([]BackupInfo, error) {
	stored, err := s.sink.List(ctx)
	if err != nil {
		return nil, err
	}
	var failed []BackupInfo
	s.mu.RLock()
	for _, entry := range s.backups {
		if entry.info.Status == BackupStatusFailed {
			failed = append(failed, entry.info)
		}
	}
	s.mu.RUnlock()
	if len(failed) == 0 {
		return stored, nil
	}

	result := slices.Clone(failed)
	for _, info := range stored {
		if !slices.ContainsFunc(failed, func(f BackupInfo) bool { return f.ID == info.ID }) {
			result = append(result, info)
		}
	}
	slices.SortStableFunc(result, func(a, b BackupInfo) int { return b.Timestamp.Compare(a.Timestamp) })
	return result, nil
}

// GetBackup returns metadata for a specific backup by ID.
func (s *BackupService) GetBackup(ctx context.Context, id string) (*BackupInfo, error) {
	if id == "" {
		return nil, &BackupEmptyIDError{}
	}
	s.mu.RLock()
	entry, ok := s.backups[id]
	s.mu.RUnlock()
	if ok {
		info := entry.info
		return &info, nil
	}
	if s.sink != nil {
		return s.sink.ReadInfo(ctx, id)
	}
	return nil, &BackupNotFoundError{ID: id}
}

// DeleteBackup removes a backup by ID, a failed attempt included. An attempt
// the sink holds nothing of is removed from this service's record alone.
func (s *BackupService) DeleteBackup(ctx context.Context, id string) error {
	if id == "" {
		return &BackupEmptyIDError{}
	}
	if s.sink != nil {
		s.mu.Lock()
		entry, held := s.backups[id]
		delete(s.backups, id)
		s.mu.Unlock()
		err := s.sink.Delete(ctx, id)
		if err == nil || !held || entry.info.Status != BackupStatusFailed {
			return err
		}
		if errors.As(err, new(*BackupNotFoundError)) {
			return nil
		}
		// What the attempt left in the sink is still there, so it stays listed.
		s.storeBackup(id, entry)
		return err
	}
	s.mu.Lock()
	_, ok := s.backups[id]
	if !ok {
		s.mu.Unlock()
		return &BackupNotFoundError{ID: id}
	}
	delete(s.backups, id)
	s.mu.Unlock()
	return nil
}

// resolveDEK resolves entry's key-wrap provider and unwraps its DEK,
// returning a ready AEAD cipher for decrypting its shards. keyRefOverride,
// when non-empty, is used in place of the envelope's own stored KeyRef --
// the provider is always the one the envelope names; only the reference is
// overridable. Returns *BackupDecryptionFailedError on an unregistered
// provider or an Unwrap failure (wrong KEK or a tampered wrapped DEK),
// deliberately not distinguishing the two.
func (s *BackupService) resolveDEK(ctx context.Context, entry *backupEntry, keyRefOverride string) (cipher.AEAD, error) {
	envelope := entry.envelope
	if envelope == nil {
		return nil, &BackupDecryptionFailedError{BackupID: entry.info.ID, Err: &keywrap.UnwrapFailedError{}}
	}

	provider, err := keywrap.Lookup(s.keyWrapRegistry(), envelope.ProviderID)
	if err != nil {
		return nil, wrapKeyWrapLookupError(err, entry.info.ID)
	}

	keyRef := envelope.KeyRef
	if keyRefOverride != "" {
		keyRef = keyRefOverride
	}

	dek, err := provider.Unwrap(ctx, keyRef, envelope.WrappedDEK)
	if err != nil {
		return nil, &BackupDecryptionFailedError{BackupID: entry.info.ID, Err: err}
	}
	defer secure.Wipe(dek)

	// Every DEK this package ever mints is exactly dekLength (32) bytes
	// (prepareEnvelope). aes.NewCipher accepts 16/24/32-byte keys
	// unconditionally, so a Provider.Unwrap that returns anything other
	// than 32 bytes -- a buggy or malicious go-xkms-registered hardware
	// or cloud-KMS provider, since this package never controls what a
	// REGISTERED provider actually returns -- would otherwise construct
	// a silently weaker AES-128/192-GCM cipher (or simply the wrong key
	// material) instead of refusing outright.
	if len(dek) != dekLength {
		return nil, &BackupDecryptionFailedError{BackupID: entry.info.ID, Err: &keywrap.UnwrapFailedError{}}
	}

	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupDecryptionFailedError{BackupID: entry.info.ID, Err: err}
	}
	return gcm, nil
}

// checkEncryptionConsistency refuses when entry's stored metadata and its
// artifact disagree about whether the backup is encrypted -- an envelope
// present while the metadata claims EncryptionNone, or the metadata
// claiming otherwise with no envelope stored at all. Either shape means
// the metadata was edited independently of the cryptographic artifact: an
// attacker who flips BackupInfo.Encryption to "none" and substitutes
// plaintext still leaves the ORIGINAL envelope in the sink unless they
// also remove it, and this is what catches that (go-qrdb security
// review, backup-encrypt-default #B2).
func checkEncryptionConsistency(entry *backupEntry) error {
	claimsEncrypted := entry.info.Encryption != EncryptionNone
	hasEnvelope := entry.envelope != nil
	if claimsEncrypted != hasEnvelope {
		return &BackupMetadataMismatchError{BackupID: entry.info.ID}
	}
	return nil
}

// resolveManifest unwraps entry's DEK (resolveDEK) and authenticates its
// manifest, cross-checking the manifest's own backup ID, destination and
// provider against the trusted metadata it was read alongside. A
// mismatch means the envelope, the manifest, and the metadata were not
// all assembled together -- e.g. an envelope/manifest pair borrowed from
// a different backup under the same provider and key reference (go-qrdb
// security review, backup-encrypt-default #B2/#B3).
func (s *BackupService) resolveManifest(ctx context.Context, entry *backupEntry, keyRefOverride string) (cipher.AEAD, *backupManifest, error) {
	gcm, err := s.resolveDEK(ctx, entry, keyRefOverride)
	if err != nil {
		return nil, nil, err
	}
	envelope := entry.envelope
	// The envelope names the format version it was written under
	// (BackupEnvelope.FormatVersion's own doc comment); refusing an
	// unrecognized one here, before it is used to derive the manifest
	// AAD, means a future format this build does not understand is a
	// typed refusal rather than this build's current AAD shape silently
	// misapplied to bytes a different format produced.
	if envelope.FormatVersion != envelopeFormatVersion {
		return nil, nil, &BackupEnvelopeVersionError{BackupID: entry.info.ID, FormatVersion: envelope.FormatVersion}
	}
	aad := buildManifestAAD(entry.info.ID, entry.info.Destination, envelope.FormatVersion)
	manifest, err := openManifest(gcm, envelope.SealedManifest, aad, entry.info.ID)
	if err != nil {
		return nil, nil, err
	}
	// Likewise the manifest's own recorded algorithm: it is authenticated
	// (sealed under the backup's DEK), so a value other than this
	// build's one supported algorithm cannot be a tamper this build
	// could still safely decrypt under -- it is a format this build does
	// not implement.
	if manifest.Algorithm != manifestAlgorithm {
		return nil, nil, &BackupManifestAlgorithmError{BackupID: entry.info.ID, Algorithm: manifest.Algorithm}
	}
	if manifest.BackupID != entry.info.ID || manifest.Destination != entry.info.Destination || manifest.ProviderID != envelope.ProviderID {
		return nil, nil, &BackupMetadataMismatchError{BackupID: entry.info.ID}
	}
	return gcm, manifest, nil
}

// manifestDigests indexes manifest's shard-digest list by shard ID.
func manifestDigests(manifest *backupManifest) map[uint64]string {
	digests := make(map[uint64]string, len(manifest.Shards))
	for _, ms := range manifest.Shards {
		digests[ms.ShardID] = ms.Digest
	}
	return digests
}

// manifestShardIDs returns manifest's own recorded shard IDs -- the
// authenticated original shard set, which CreateBackup always records in
// sorted order.
func manifestShardIDs(manifest *backupManifest) []uint64 {
	ids := make([]uint64, len(manifest.Shards))
	for i, ms := range manifest.Shards {
		ids[i] = ms.ShardID
	}
	return ids
}

// verifyAndDecryptShard authenticates shardID's stored bytes against its
// recorded manifest digest and decrypts them under gcm, bound to the same
// AAD CreateBackup sealed them under. Returns *BackupShardNotFoundError
// when shardID has no stored payload or no manifest entry, and
// *BackupShardIntegrityError when its digest or its AEAD tag does not
// match. Shared by RestoreBackup (every target shard, before importing
// any) and DecryptBackupShard so both apply IDENTICAL checks.
func (s *BackupService) verifyAndDecryptShard(entry *backupEntry, digests map[uint64]string, gcm cipher.AEAD, shardID uint64) ([]byte, error) {
	data, ok := entry.shards[shardID]
	if !ok {
		return nil, &BackupShardNotFoundError{BackupID: entry.info.ID, ShardID: shardID}
	}
	wantDigest, inManifest := digests[shardID]
	if !inManifest {
		return nil, &BackupShardNotFoundError{BackupID: entry.info.ID, ShardID: shardID}
	}
	if shardDigest(data) != wantDigest {
		return nil, &BackupShardIntegrityError{}
	}
	aad := buildShardAAD(entry.info.ID, entry.info.Destination, shardID, entry.envelope.FormatVersion)
	return decryptShard(gcm, aad, data)
}

// RestoreBackup restores data from a backup. When ValidateFirst is set,
// the backup is verified before restoration begins.
//
// Every target shard is authenticated and decrypted (or, for an
// EncryptionNone backup, confirmed present) BEFORE any shard is imported.
// A tampered, substituted, or missing shard aborts the WHOLE restore with
// a typed top-level error and imports NOTHING -- a tampered shard never
// leaves an earlier shard already imported with no top-level error to
// show for it (go-qrdb security review, backup-encrypt-default #B1). Only
// an OPERATIONAL failure during the import itself (the underlying store
// refused it, after every shard already passed verification) is reported
// per-shard rather than aborting the shards that already succeeded.
func (s *BackupService) RestoreBackup(ctx context.Context, opts RestoreOptions) (result *RestoreResult, resultErr error) {
	if opts.BackupID == "" {
		return nil, &BackupEmptyIDError{}
	}
	if s.units != nil {
		return s.restoreStandaloneBackup(ctx, opts)
	}
	if opts.Part != RestorePartAll {
		return nil, &BackupAddressingModeError{Field: "part", Mode: BackupRunModeRaft}
	}

	entry, err := s.loadEntry(ctx, opts.BackupID)
	if err != nil {
		return nil, err
	}

	start := time.Now()

	// Optional pre-restore verification.
	if opts.ValidateFirst {
		verifyResult, err := s.verifyEntry(entry)
		if err != nil {
			return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: err}
		}
		if !verifyResult.Valid {
			return nil, &BackupChecksumMismatchError{
				Expected: verifyResult.ExpectedChecksum,
				Actual:   verifyResult.ActualChecksum,
			}
		}
	}

	// B2: the stored metadata and the artifact must agree about whether
	// this backup is encrypted.
	if err := checkEncryptionConsistency(entry); err != nil {
		return nil, err
	}
	claimsEncrypted := entry.info.Encryption != EncryptionNone

	if !claimsEncrypted {
		// The caller must opt in explicitly to restore a plaintext
		// backup -- never inferred from the backup's own stored state,
		// which an attacker who also deletes the envelope object can
		// make internally consistent (see AllowPlaintext's own doc
		// comment). Refused before the gate: an unrequested plaintext
		// restore never reaches the audit trail as a "permitted"
		// decision at all.
		if !opts.AllowPlaintext {
			return nil, &BackupPlaintextRestoreNotAllowedError{BackupID: opts.BackupID}
		}
		if err := s.auditPlaintextGate(ctx, opts.BackupID, entry.info.Destination, "backup.restore"); err != nil {
			return nil, err
		}
		defer func() {
			// A restore with one or more failed target shards
			// (result.Errors non-empty) returns (result, nil) --
			// resultErr alone would settle this as a success. Treat a
			// non-empty Errors list as a failed settle too (go-qrdb
			// security review, backup-encrypt-default round 4, B5
			// online), distinguishing a restore that imported NOTHING
			// (ShardsRestored == 0 -- the target shard was never
			// touched) from one that imported SOME of the backup's
			// shards but not all: the two leave the target in very
			// different states, and an operator reading the audit
			// trail afterward needs to tell them apart.
			var importFailureReason string
			if result != nil && len(result.Errors) > 0 {
				if result.ShardsRestored == 0 {
					importFailureReason = "total-import-failure"
				} else {
					importFailureReason = "partial-import-failure"
				}
			}
			s.auditPlaintextSettle(ctx, opts.BackupID, entry.info.Destination, "backup.restore", resultErr, importFailureReason)
		}()
	}

	// Resolve and unwrap the backup's DEK, and authenticate its manifest,
	// once, up front: a wrong KEK, an unregistered provider, or a
	// tampered manifest cannot decrypt or authenticate ANY shard (they
	// all share the same DEK and the same manifest), so it is a
	// whole-restore failure before any shard is touched.
	var (
		gcm      cipher.AEAD
		manifest *backupManifest
		digests  map[uint64]string
	)
	if claimsEncrypted {
		gcm, manifest, err = s.resolveManifest(ctx, entry, opts.DecryptionKeyRef)
		if err != nil {
			return nil, err
		}
		if err := requireRaftManifest(manifest); err != nil {
			return nil, err
		}
		digests = manifestDigests(manifest)
	}

	// Determine which shards to restore. For an encrypted backup with no
	// explicit target, the default is the MANIFEST's own recorded shard
	// set -- the authenticated original -- never the artifact's own
	// (possibly shrunk) shard map: a shard dropped from storage is then
	// caught by verification below instead of silently restoring fewer
	// shards with no error at all (go-qrdb security review,
	// backup-encrypt-default #B3).
	targetShards := opts.TargetShards
	if len(targetShards) == 0 {
		if manifest != nil {
			targetShards = manifestShardIDs(manifest)
		} else {
			targetShards = make([]uint64, 0, len(entry.shards))
			for shardID := range entry.shards {
				targetShards = append(targetShards, shardID)
			}
		}
	}

	if err := s.checkPlatformShards(ctx, targetShards); err != nil {
		return nil, err
	}

	// PASS 1: authenticate and decrypt (or, for plaintext, confirm the
	// presence of) EVERY target shard before importing any of them.
	plaintexts := make(map[uint64][]byte, len(targetShards))
	for _, shardID := range targetShards {
		if err := ctx.Err(); err != nil {
			return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: err}
		}
		if manifest != nil {
			pt, verifyErr := s.verifyAndDecryptShard(entry, digests, gcm, shardID)
			if verifyErr != nil {
				return nil, &BackupVerificationFailedError{BackupID: opts.BackupID, ShardID: shardID, Err: verifyErr}
			}
			plaintexts[shardID] = pt
			continue
		}
		data, ok := entry.shards[shardID]
		if !ok {
			return nil, &BackupVerificationFailedError{
				BackupID: opts.BackupID,
				ShardID:  shardID,
				Err:      &BackupShardNotFoundError{BackupID: opts.BackupID, ShardID: shardID},
			}
		}
		plaintexts[shardID] = data
	}

	// PASS 2: import. Every target shard already passed verification in
	// pass 1; a failure here is an OPERATIONAL one (the underlying store
	// refused the import), reported per-shard rather than retroactively
	// undoing the shards that already succeeded.
	var (
		restored atomic.Int32
		errs     []ShardError
		errMu    sync.Mutex
	)

	for _, shardID := range targetShards {
		if err := ctx.Err(); err != nil {
			return &RestoreResult{
				BackupID:       opts.BackupID,
				ShardsRestored: int(restored.Load()),
				Duration:       time.Since(start),
				Errors:         errs,
			}, &BackupRestoreError{BackupID: opts.BackupID, Err: err}
		}

		// Prefer the SAFETY-GUARDED online path when the provider supports
		// it: the shard may still be RUNNING (this is the live REST/gRPC/CLI
		// restore path), and plain RestoreShard's ImportSnapshot always
		// refuses a running shard. A provider that does not implement
		// OnlineShardRestorer (e.g. a simple test double) falls back to
		// RestoreShard, which requires the shard to already be stopped —
		// exactly the OFFLINE boot-time restore pattern.
		restoreErr := s.restoreShard(ctx, shardID, plaintexts[shardID])
		if restoreErr != nil {
			errMu.Lock()
			errs = append(errs, ShardError{
				ShardID: shardID,
				Message: restoreErr.Error(),
			})
			errMu.Unlock()
			continue
		}

		restored.Add(1)
	}

	result = &RestoreResult{
		BackupID:       opts.BackupID,
		ShardsRestored: int(restored.Load()),
		Duration:       time.Since(start),
		Errors:         errs,
	}

	return result, nil
}

// restoreShard restores a single shard, preferring the provider's
// SAFETY-GUARDED OnlineShardRestorer when available.
func (s *BackupService) restoreShard(ctx context.Context, shardID uint64, data []byte) error {
	if online, ok := s.provider.(OnlineShardRestorer); ok {
		return online.RestoreShardOnline(ctx, shardID, data)
	}
	return s.provider.RestoreShard(ctx, shardID, data)
}

// SetShardRestarter wires a ShardRestarter into svc's underlying host-backed
// ShardSnapshotProvider, enabling ONLINE restore (RestoreShardOnline) for the
// dedicated shards the restarter manages — e.g. server.RaftBackendFactory for
// its dedicated per-database Raft shards. Callers construct their
// IsolationRaft factory only after the core service graph (including the
// backup service returned by NewBackupService) already exists, so this is
// the late-binding wiring point: call it once the factory exists, before
// serving traffic. It is a safe no-op when svc is not a *BackupService (e.g.
// a test double), when its provider is not host-backed, or when restarter is
// nil.
func SetShardRestarter(svc BackupServicer, restarter ShardRestarter) {
	if restarter == nil {
		return
	}
	bs, ok := svc.(*BackupService)
	if !ok {
		return
	}
	p, ok := bs.provider.(*hostShardSnapshotProvider)
	if !ok {
		return
	}
	p.mu.Lock()
	p.restarter = restarter
	p.mu.Unlock()
}

// DecryptBackupShard returns shardID's plaintext from backup id, applying
// the SAME checks RestoreBackup applies to every target shard: the stored
// metadata and the artifact must agree about encryption
// (checkEncryptionConsistency), the manifest must authenticate and
// cross-check cleanly (resolveManifest), and shardID's own digest and AEAD
// tag must verify (verifyAndDecryptShard). decryptionKeyRef overrides the
// envelope's own stored key reference, exactly like
// RestoreOptions.DecryptionKeyRef; left empty, the stored reference is
// used. allowPlaintext is the same explicit opt-in
// RestoreOptions.AllowPlaintext is -- a backup whose stored state is
// plaintext is refused with *BackupPlaintextRestoreNotAllowedError unless
// this is true.
//
// It exists for callers that must read and apply a single shard OUTSIDE
// RestoreBackup's own per-shard dispatch (which prefers
// OnlineShardRestorer.RestoreShardOnline and its live-restore safety
// guards) -- currently only qrdbd's offline, boot-time disaster-recovery
// restore (cmd/qrdbd/restore.go), which stops and restarts the shard
// around the import in a sequence RestoreBackup's own online dispatch does
// not perform.
//
// Unlike RestoreBackup, this method emits NO audit record of its own: the
// offline restore path's own plaintext gate/settle brackets its WHOLE
// sequence (decrypt, bootstrap, stop, import, restart), not merely this
// one decrypt step, so restoreShardFromBackup -- the only caller --
// performs the gate before calling this and the settle after the entire
// sequence completes, carrying the sequence's real final outcome rather
// than this function's own (go-qrdb security review,
// backup-encrypt-default round 4, B5 offline).
func (s *BackupService) DecryptBackupShard(ctx context.Context, id string, shardID uint64, decryptionKeyRef string, allowPlaintext bool) ([]byte, error) {
	if id == "" {
		return nil, &BackupEmptyIDError{}
	}

	entry, err := s.loadEntry(ctx, id)
	if err != nil {
		return nil, err
	}

	if err := checkEncryptionConsistency(entry); err != nil {
		return nil, err
	}

	if entry.info.Encryption == EncryptionNone {
		if !allowPlaintext {
			return nil, &BackupPlaintextRestoreNotAllowedError{BackupID: id}
		}
		data, ok := entry.shards[shardID]
		if !ok {
			return nil, &BackupShardNotFoundError{BackupID: id, ShardID: shardID}
		}
		return data, nil
	}

	gcm, manifest, err := s.resolveManifest(ctx, entry, decryptionKeyRef)
	if err != nil {
		return nil, err
	}
	if err := requireRaftManifest(manifest); err != nil {
		return nil, err
	}
	plaintext, err := s.verifyAndDecryptShard(entry, manifestDigests(manifest), gcm, shardID)
	if err != nil {
		return nil, err
	}
	return plaintext, nil
}

// VerifyBackup reports whether a backup is intact. It recomputes the stored
// checksum and, for an encrypted backup, unwraps the backup's data key and
// authenticates its sealed manifest: every shard or unit the manifest lists
// must be stored with the digest the manifest records. The checksum alone
// cannot show that, because it is stored beside the artifacts in the clear.
// Verifying an encrypted backup therefore needs the key it was sealed with.
// An EncryptionNone backup has no manifest, so only its checksum is checked.
//
// A backup that fails a check is a result with Valid false and the reasons
// in Errors, not an error.
func (s *BackupService) VerifyBackup(ctx context.Context, id string) (*VerifyResult, error) {
	return s.VerifyBackupWithKeyRef(ctx, id, "")
}

// VerifyBackupWithKeyRef is VerifyBackup with keyRef in place of the key
// reference the backup records. An empty keyRef uses the recorded one.
func (s *BackupService) VerifyBackupWithKeyRef(ctx context.Context, id, keyRef string) (*VerifyResult, error) {
	if id == "" {
		return nil, &BackupEmptyIDError{}
	}

	entry, err := s.loadEntry(ctx, id)
	if err != nil {
		return nil, err
	}

	result, err := s.verifyEntry(entry)
	if err != nil {
		return nil, err
	}
	if err := checkEncryptionConsistency(entry); err != nil {
		result.Errors = append(result.Errors, "envelope: "+err.Error())
		result.Valid = false
		return result, nil
	}
	if entry.envelope == nil {
		return result, nil
	}
	if reasons := s.verifyManifest(ctx, entry, keyRef); len(reasons) > 0 {
		result.Errors = append(result.Errors, reasons...)
		result.Valid = false
	}
	return result, nil
}

// verifyManifest authenticates entry's sealed manifest and checks every
// stored artifact against it. It returns why the backup is not intact, and
// nothing when it is.
func (s *BackupService) verifyManifest(ctx context.Context, entry *backupEntry, keyRef string) []string {
	_, manifest, err := s.resolveManifest(ctx, entry, keyRef)
	if err != nil {
		return []string{"manifest: " + err.Error()}
	}

	switch manifest.RunMode {
	case BackupRunModeRaft:
		return verifyRaftManifest(entry, manifest)
	case BackupRunModeStandalone:
		return verifyStandaloneManifest(entry, manifest)
	default:
		return []string{"manifest: unknown run mode " + strconv.Quote(string(manifest.RunMode))}
	}
}

// verifyRaftManifest checks every shard a raft backup's manifest lists.
func verifyRaftManifest(entry *backupEntry, manifest *backupManifest) []string {
	var reasons []string
	listed := make(map[uint64]struct{}, len(manifest.Shards))
	for _, ms := range manifest.Shards {
		listed[ms.ShardID] = struct{}{}
		if reason := artifactFault(entry, ms.ShardID, ms.Digest); reason != "" {
			reasons = append(reasons, "shard "+strconv.FormatUint(ms.ShardID, 10)+": "+reason)
		}
	}
	return append(reasons, unlistedArtifacts(entry, listed)...)
}

// verifyStandaloneManifest checks every unit a standalone backup's manifest
// lists, naming a missing or altered one.
func verifyStandaloneManifest(entry *backupEntry, manifest *backupManifest) []string {
	var reasons []string
	listed := make(map[uint64]struct{}, len(manifest.Units))
	for _, mu := range manifest.Units {
		listed[mu.Artifact] = struct{}{}
		if reason := artifactFault(entry, mu.Artifact, mu.Digest); reason != "" {
			unit := BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID}
			reasons = append(reasons, "unit "+unit.Name()+": "+reason)
		}
	}
	return append(reasons, unlistedArtifacts(entry, listed)...)
}

// artifactFault says what is wrong with a stored artifact whose manifest
// records digest, or "" when nothing is.
func artifactFault(entry *backupEntry, artifact uint64, digest string) string {
	data, ok := entry.shards[artifact]
	if !ok {
		return "not found in the backup"
	}
	if got := shardDigest(data); got != digest {
		return "digest mismatch: expected " + digest + ", got " + got
	}
	return ""
}

// unlistedArtifacts names, in order, the stored artifacts a manifest does
// not list.
func unlistedArtifacts(entry *backupEntry, listed map[uint64]struct{}) []string {
	var unlisted []uint64
	for id := range entry.shards {
		if _, ok := listed[id]; !ok {
			unlisted = append(unlisted, id)
		}
	}
	slices.Sort(unlisted)
	var reasons []string
	for _, id := range unlisted {
		reasons = append(reasons, "artifact "+strconv.FormatUint(id, 10)+": not listed in the manifest")
	}
	return reasons
}

// verifyEntry performs the actual checksum verification on a backup entry.
// The checksum covers exactly what is stored -- ciphertext for an
// encrypted backup -- so this step never needs key material: it is an
// integrity check (SHA-256), not an authenticity check. VerifyBackup
// authenticates the manifest on top of it; a restore does so itself.
func (s *BackupService) verifyEntry(entry *backupEntry) (*VerifyResult, error) {
	hasher := sha256.New()

	// Compute checksum in deterministic shard order.
	shardIDs := make([]uint64, 0, len(entry.shards))
	for id := range entry.shards {
		shardIDs = append(shardIDs, id)
	}
	sort.Slice(shardIDs, func(i, j int) bool { return shardIDs[i] < shardIDs[j] })

	for _, shardID := range shardIDs {
		_, _ = hasher.Write(entry.shards[shardID])
	}
	actualChecksum := hex.EncodeToString(hasher.Sum(nil))

	var errs []string
	checksumMatch := actualChecksum == entry.info.Checksum
	if !checksumMatch {
		errs = append(errs, "checksum mismatch: expected "+entry.info.Checksum+", got "+actualChecksum)
	}

	if entry.info.Status == BackupStatusFailed {
		errs = append(errs, "backup status is failed: "+entry.info.ErrorMessage)
	}

	return &VerifyResult{
		Valid:            checksumMatch && entry.info.Status == BackupStatusComplete,
		ChecksumMatch:    checksumMatch,
		ExpectedChecksum: entry.info.Checksum,
		ActualChecksum:   actualChecksum,
		Errors:           errs,
	}, nil
}

// storeBackup safely stores a backup entry in the registry.
func (s *BackupService) storeBackup(id string, entry *backupEntry) {
	s.mu.Lock()
	s.backups[id] = entry
	s.mu.Unlock()
}

// errBackupOwnerUnknown is the cause of a BackupShardOwnerUnresolvedError
// for a shard no tenant is recorded as owning on this node.
var errBackupOwnerUnknown = errors.New("no owning tenant is recorded for it on this node")

// errBackupPolicyReaderUnwired is the cause of a
// BackupShardOwnerUnresolvedError on a node whose tenant service cannot
// answer the isolation policy.
var errBackupPolicyReaderUnwired = errors.New("the tenant isolation policy cannot be read on this node")

// ShardTenantResolver names the tenant that owns a dedicated shard running on
// this node. server.RaftBackendFactory satisfies it.
type ShardTenantResolver interface {
	// ShardTenant returns the tenant owning shardID, or ok=false when this
	// node knows no owner.
	ShardTenant(shardID uint64) (tenantID string, ok bool)
}

// BackupIsolationReader reads what decides whether a tenant is strict: its
// record and the cluster isolation floor. The tenant service satisfies it.
type BackupIsolationReader interface {
	tenant.ClusterIsolationPolicyReader
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
}

// platformBackupGuard keeps a strict tenant's groups out of platform backup.
// A shard snapshot carries its group's records decrypted, so a platform
// backup of one would hold the tenant's data under an operator's key.
type platformBackupGuard struct {
	owners ShardTenantResolver
	policy BackupIsolationReader
}

// SetPlatformBackupGuard makes svc refuse to back up or restore the groups of
// a strict tenant. Every BackupServicer verb is a platform verb: the backup:*
// permissions admit only the system tenant. Like SetShardRestarter it is
// called once the dedicated-shard factory exists, before traffic is served;
// before that no tenant's shard runs on the node. tenants is the node's
// tenant service; one that cannot answer the isolation policy refuses every
// tenant's shard. It is a no-op when svc is not a *BackupService or owners is
// nil.
func SetPlatformBackupGuard(svc BackupServicer, owners ShardTenantResolver, tenants any) {
	bs, ok := svc.(*BackupService)
	if !ok || owners == nil {
		return
	}
	policy, _ := tenants.(BackupIsolationReader)
	bs.mu.Lock()
	bs.platformGuard = &platformBackupGuard{owners: owners, policy: policy}
	bs.mu.Unlock()
}

// check returns nil when the platform may back up or restore shardID, a
// *BackupStrictTenantError when a strict tenant owns it, and a
// *BackupShardOwnerUnresolvedError when that cannot be determined.
func (g *platformBackupGuard) check(ctx context.Context, shardID uint64) error {
	if shardID == shard.ShardKV {
		return nil
	}
	tenantID, ok := g.owners.ShardTenant(shardID)
	if !ok || tenantID == "" {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: errBackupOwnerUnknown}
	}
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	if g.policy == nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: errBackupPolicyReaderUnwired}
	}
	info, err := g.policy.GetTenant(tenant.WithTenantID(ctx, tenantid.System), tenantID)
	if err != nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: err}
	}
	if info == nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: tenant.ErrTenantNotFound}
	}
	// The isolation policy governs isolated tenants only: a shared tenant's
	// records are the platform store's.
	if info.EffectiveIsolationType() == tenant.IsolationPrefix {
		return nil
	}
	floor, err := g.policy.ClusterIsolationPolicy(ctx)
	if err != nil {
		return &BackupShardOwnerUnresolvedError{ShardID: shardID, Err: err}
	}
	if tenant.EffectiveIsolationPolicy(floor, info.IsolationPolicy) != tenant.ClusterIsolationPolicyOperatorAccess {
		return &BackupStrictTenantError{ShardID: shardID}
	}
	return nil
}

// checkPlatformShards refuses the first of shardIDs the platform may not back
// up or restore.
func (s *BackupService) checkPlatformShards(ctx context.Context, shardIDs []uint64) error {
	s.mu.RLock()
	guard := s.platformGuard
	s.mu.RUnlock()
	if guard == nil {
		return nil
	}
	for _, shardID := range shardIDs {
		if err := guard.check(ctx, shardID); err != nil {
			return err
		}
	}
	return nil
}

// platformShards returns the shards of available a backup that names none
// covers: every one except a strict tenant's. A shard whose owner cannot be
// determined fails the backup, so it is never silently left out.
func (s *BackupService) platformShards(ctx context.Context, available []uint64) ([]uint64, error) {
	covered := make([]uint64, 0, len(available))
	for _, shardID := range available {
		err := s.checkPlatformShards(ctx, []uint64{shardID})
		var strict *BackupStrictTenantError
		if errors.As(err, &strict) {
			continue
		}
		if err != nil {
			return nil, err
		}
		covered = append(covered, shardID)
	}
	return covered, nil
}

// BackupStrictTenantError is returned when a platform backup or restore names
// a shard of a tenant under strict isolation. The message names the shard and
// not the tenant.
type BackupStrictTenantError struct {
	ShardID uint64
}

func (e *BackupStrictTenantError) Error() string {
	return "service: shard " + strconv.FormatUint(e.ShardID, 10) +
		" belongs to a tenant under strict isolation; a platform backup or restore of it is refused"
}

// BackupShardOwnerUnresolvedError is returned when a platform backup or
// restore covers a shard whose owning tenant, or that tenant's isolation
// policy, cannot be determined. It fails closed: the shard may be a strict
// tenant's.
type BackupShardOwnerUnresolvedError struct {
	ShardID uint64
	Err     error
}

func (e *BackupShardOwnerUnresolvedError) Error() string {
	return "service: backup or restore of shard " + strconv.FormatUint(e.ShardID, 10) +
		" refused: whether a strict tenant owns it cannot be determined: " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *BackupShardOwnerUnresolvedError) Unwrap() error { return e.Err }
