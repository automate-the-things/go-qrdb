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
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// LogService is the named verifiable-log service every protocol handler
// delegates to: RFC 9162 Merkle tree logs addressed by tenant, database and
// log, replicated through the tenant's group (docs/databases/architecture.md,
// "Verifiable logs"). A proof response carries the hashes and both sizes, so a
// client verifies it with the same library without trusting the server.
//
// NewLogService builds it in a binary built with the qrdb_vlog tag; without
// the tag it refuses with *vlog.NotCompiledError.
type LogService interface {
	CreateLog(ctx context.Context, req *CreateLogRequest) (*CreateLogResponse, error)
	ListLogs(ctx context.Context, req *ListLogsRequest) (*ListLogsResponse, error)
	Append(ctx context.Context, req *AppendRequest) (*AppendResponse, error)
	GetEntries(ctx context.Context, req *GetEntriesRequest) (*GetEntriesResponse, error)
	ProveInclusion(ctx context.Context, req *InclusionRequest) (*InclusionResponse, error)
	ProveConsistency(ctx context.Context, req *ConsistencyRequest) (*ConsistencyResponse, error)
	Head(ctx context.Context, req *HeadRequest) (*HeadResponse, error)
	SignHead(ctx context.Context, req *SignHeadRequest) (*SignHeadResponse, error)
	AddCosignatures(ctx context.Context, req *AddCosignaturesRequest) (*AddCosignaturesResponse, error)
	RotateKey(ctx context.Context, req *RotateKeyRequest) (*RotateKeyResponse, error)
	ExpireBodies(ctx context.Context, req *ExpireBodiesRequest) (*ExpireBodiesResponse, error)

	// CreateWatch, ListWatches, DeleteWatch and Cosign are the node's side
	// as a cosigner of logs it does not hold.
	CreateWatch(ctx context.Context, req *CreateWatchRequest) (*vlog.Watch, error)
	ListWatches(ctx context.Context, req *ListWatchesRequest) ([]vlog.Watch, error)
	DeleteWatch(ctx context.Context, req *DeleteWatchRequest) error
	Cosign(ctx context.Context, req *CosignRequest) (*CosignResponse, error)
}

// LogServiceConfig is what NewLogService composes.
type LogServiceConfig struct {
	// Resolver routes a tenant to the group that holds its logs; the log
	// service shares the audit resolver.
	Resolver AuditShardResolver

	// AuditResolver routes a tenant to the group its replicated audit
	// logger writes: every read and write of the reserved system database,
	// the audit instance's home, goes there, so the audit reader and writer
	// use one group. A barrier tenant's audit trail stays on the system
	// shard while its own logs live in its home group. Nil routes the
	// system database through Resolver.
	AuditResolver AuditShardResolver

	// Databases resolves the database each request names, so a database
	// with a barrier of its own is refused before any key or log is touched.
	Databases LogDatabaseLookup

	// Signers creates each log's head-signing key and signs with it: a
	// composer's hardware or KMS provider (server.WithHeadSignerProvider),
	// or, when nil, the software provider over the log's own sealed
	// k/<version> record.
	Signers vlog.HeadSignerProvider

	// Watches is the replicated store that holds the logs this node cosigns
	// and the last checkpoint it cosigned of each. Nil refuses the watch
	// methods and Cosign with *SubsystemNotConfiguredError.
	Watches vlog.WatchStore

	// Clock times the cosignatures; nil is the real clock.
	Clock clock.Clock
}

// LogDatabaseLookup resolves the database a verifiable log names, as tenantID
// owns it; *database.Manager implements it. A name with no record answers
// *database.NotFoundError.
type LogDatabaseLookup interface {
	GetOwned(name, tenantID string) (*database.Database, error)
}

var _ LogDatabaseLookup = (*database.Manager)(nil)

// LogFenceInitializer writes the log-only drop-fence marker of a database
// that has none (StoreResolver.LogFenceTarget): a barrier tenant's database
// created before its logs were fenced in the tenant's home group. The log
// service calls it with the incarnation it admits a write under, before the
// write's guard is evaluated against that marker.
type LogFenceInitializer interface {
	// InitDatabaseLogFence writes incarnation as the (tenantID, db)
	// database's log marker only if the marker is absent. A marker that is
	// present -- live, of any incarnation, or a drop's tombstone -- is left
	// as it is, for the write's guard to decide.
	InitDatabaseLogFence(ctx context.Context, tenantID, db, incarnation string) error
}

var _ LogFenceInitializer = (*KeyspaceReclaimService)(nil)

// LogRef names one log. An empty TenantID is the caller's own tenant; any
// other tenant is refused before the group is reached (tenant.Confine).
type LogRef struct {
	TenantID string
	Database string
	Log      string
}

// CreateLogRequest creates a log. A non-empty SigningKeyType has the
// HeadSignerProvider create the log's first head-signing key of that type;
// without one the log has no key, and SignHead refuses it until RotateKey
// gives it one. Cosigners are the keys whose cosignatures AddCosignatures
// takes, and CosignThreshold the number of their parties that make a
// checkpoint co-signed; both are zero for a log that is not co-signed.
type CreateLogRequest struct {
	LogRef
	Origin            string
	VerifierKeys      []string
	AllowExpireBodies bool
	SigningKeyType    vlog.SignatureType
	Cosigners         []vlog.CosignerKey
	CosignThreshold   int
}

// CreateLogResponse names the created log and, when it has one, the key the
// descriptor records for it.
type CreateLogResponse struct {
	ID  vlog.LogID
	Key *vlog.HeadKey
}

// RotateKeyRequest has the HeadSignerProvider create the log's next key, of
// SigningKeyType.
type RotateKeyRequest struct {
	LogRef
	SigningKeyType vlog.SignatureType
}

// RotateKeyResponse holds the key that now signs the log's heads.
type RotateKeyResponse struct {
	Key vlog.HeadKey
}

// ListLogsRequest lists the logs in one database.
type ListLogsRequest struct {
	TenantID string
	Database string
}

// ListLogsResponse holds the database's logs, in name order.
type ListLogsResponse struct {
	Logs []vlog.LogID
}

// AppendRequest appends entries, at most vlog.MaxAppendPerCommand.
type AppendRequest struct {
	LogRef
	Entries [][]byte
}

// AppendResponse holds the index the first entry was given; the rest follow
// it in order.
type AppendResponse struct {
	FirstIndex uint64
	Count      int
}

// GetEntriesRequest reads up to Limit entries from From.
type GetEntriesRequest struct {
	LogRef
	From  uint64
	Limit int
}

// GetEntriesResponse holds the entries read.
type GetEntriesResponse struct {
	Entries []vlog.Entry
}

// InclusionRequest asks for the proof that entry Index is in the tree of
// Size entries.
type InclusionRequest struct {
	LogRef
	Index uint64
	Size  uint64
}

// InclusionResponse is an RFC 9162 inclusion proof.
type InclusionResponse struct {
	Index  uint64
	Size   uint64
	Hashes [][]byte
}

// ConsistencyRequest asks for the proof that the tree of Size1 entries is a
// prefix of the tree of Size2.
type ConsistencyRequest struct {
	LogRef
	Size1 uint64
	Size2 uint64
}

// ConsistencyResponse is an RFC 9162 consistency proof.
type ConsistencyResponse struct {
	Size1  uint64
	Size2  uint64
	Hashes [][]byte
}

// HeadRequest reads a log's head. Cosigned asks for the newest checkpoint
// that meets the log's cosigner threshold in place of the latest one.
type HeadRequest struct {
	LogRef
	Cosigned bool
}

// HeadResponse holds the head: size, root, the lowest unexpired index and
// the checkpoint asked for with the cosignature lines stored with it. Report
// is what those lines amount to, nil for a log with no cosigners.
type HeadResponse struct {
	Head   vlog.Head
	Report *vlog.CosignReport
}

// SignHeadRequest signs the log's current head.
type SignHeadRequest struct {
	LogRef
}

// SignHeadResponse holds the signed head and its signed-note checkpoint.
type SignHeadResponse struct {
	Head       vlog.SignedHead
	Checkpoint []byte
}

// AddCosignaturesRequest hands in Checkpoint, a checkpoint note of the log
// with the signature lines of its cosigners. The log's own line may be there
// too.
type AddCosignaturesRequest struct {
	LogRef
	Checkpoint []byte
}

// AddCosignaturesResponse holds the checkpoint as the log now stores it, with
// every cosignature line it has, and what those lines amount to.
type AddCosignaturesResponse struct {
	Checkpoint []byte
	Report     vlog.CosignReport
}

// ExpireBodiesRequest removes the bodies of entries below Cutoff, on a log
// whose descriptor allows it; leaf and node hashes stay.
type ExpireBodiesRequest struct {
	LogRef
	Cutoff uint64
}

// ExpireBodiesResponse holds the number of bodies removed.
type ExpireBodiesResponse struct {
	Expired uint64
}

// CreateWatchRequest starts a watch of the log Watch.Origin names, for the
// caller's own tenant when TenantID is empty. The node makes the cosigner
// keys, so only the Name and Type of each of Watch.Cosigners are read.
type CreateWatchRequest struct {
	TenantID string
	Watch    vlog.Watch
}

// ListWatchesRequest lists the watches of a tenant.
type ListWatchesRequest struct {
	TenantID string
}

// DeleteWatchRequest ends a tenant's watch of the log of Origin.
type DeleteWatchRequest struct {
	TenantID string
	Origin   string
}

// CosignRequest hands in Checkpoint, a signed checkpoint of a log the tenant
// watches. OldSize is the size the caller believes the node cosigned last, 0
// for none, and Consistency the proof from that size to the checkpoint's.
type CosignRequest struct {
	TenantID    string
	Checkpoint  []byte
	OldSize     uint64
	Consistency [][]byte
}

// CosignResponse holds the node's cosignature lines, to be appended to the
// checkpoint they are over.
type CosignResponse struct {
	Signatures []byte
}
