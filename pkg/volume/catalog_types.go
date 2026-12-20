// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package volume

import (
	"context"
	"time"
)

// Pool is the catalog record for one named volume pool, persisted at
// PoolKey(Name) ("__sys:volumepool/pools/{name}").
type Pool struct {
	Name     string `json:"name"`
	Provider string `json:"provider"`
	// Description is free operator text.
	Description string `json:"description,omitempty"`
	// CapacityBytes is the pool's allocatable capacity. Zero means it is
	// derived from health reports (decision D4) rather than set by the
	// operator.
	CapacityBytes int64 `json:"capacityBytes"`
	// Overcommit is the factor reservations may reach: capacity *
	// overcommit. Must be >= 1.0; defaults to 1.0.
	Overcommit float64 `json:"overcommit"`
	// ReservedBytes is the sum of every assignment's reservation on this
	// pool. Maintained only by Catalog.Reserve / Catalog.Release, never
	// written directly by CreatePool or UpdatePool.
	ReservedBytes int64     `json:"reservedBytes"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// Assignment is a tenant's location: persisted at AssignmentKey(TenantID)
// ("__sys:volumepool/assign/{tenant}"). A tenant has at most one
// Assignment (invariant 3); its absence means the tenant is not placed on
// any pool.
type Assignment struct {
	TenantID string `json:"tenantId"`
	Pool     string `json:"pool"`
	// Path is tenant-relative: one clean path component (invariant 2),
	// joined onto the pool's opened Volume.Root() by the resolving layer.
	Path          string `json:"path"`
	ReservedBytes int64  `json:"reservedBytes"`
	// Retiring reports that tenant delete fenced this assignment
	// (Catalog.FenceForDelete): AdmitMove refuses it, so no move can be
	// admitted over a tenant being torn down (decision Q10).
	Retiring bool `json:"retiring,omitempty"`
}

// NodeReport is one node's health report: persisted at
// NodeReportKey(NodeID) ("__sys:volumepool/nodes/{node}"), owned
// exclusively by that node (no other writer touches it).
type NodeReport struct {
	NodeID string
	// Pools holds one entry per pool THIS node's configuration maps --
	// never every pool in the catalog. A pool absent from Pools is a pool
	// this node does not map at all, which reads the same as the node
	// never having reported it.
	Pools      map[string]PoolOnNode
	ReportedAt time.Time
}

// PoolOnNode is one node's view of one pool it maps. Internal: never
// returned by volume.Service directly (NodeReportRow, built from it, is
// the wire-facing per-node row -- see GetPool/PoolDetail).
type PoolOnNode struct {
	// Mapped is true when this node's configuration maps the pool.
	// CreatePool/UpdatePool never set this; only the reporting node does.
	Mapped bool
	Usage  Usage
	Health Health
}

// NodeHealthCounts tallies PoolView.NodeCounts, matching the
// ready/locked/unavailable/unmapped breakdown `qrdb volume-pool list` and
// `get` print.
//
// Unmapped is always 0 in this implementation: computing it needs the
// cluster's full node membership (to count a node that has never reported
// this pool at all, not merely a node whose report is stale), which this
// package does not depend on. It is populated once the health-reporting
// daemon's membership cross-reference lands.
type NodeHealthCounts struct {
	Ready       int `json:"ready"`
	Locked      int `json:"locked"`
	Unavailable int `json:"unavailable"`
	Unmapped    int `json:"unmapped"`
}

// PoolView is a Pool plus the aggregate view ListPools and GetPool report:
// measured usage, how many tenants are assigned, and a per-node health
// tally.
type PoolView struct {
	Pool
	// UsedBytes approximates physical usage from node health reports:
	// the busiest StateReady node's measured usage for this pool (see
	// usedBytesAcrossNodes), not a cluster-wide sum -- decision D1's one-
	// volume-per-pool-per-node model means there is no shared filesystem
	// to sum across. It is only as fresh as the last health report, and
	// is NOT the storage-quota reconciler's own directory walk
	// (quota.NewReconciler), which measures a specific tenant's usage,
	// not a pool's.
	UsedBytes   int64            `json:"usedBytes"`
	TenantCount int              `json:"tenantCount"`
	NodeCounts  NodeHealthCounts `json:"nodes"`
}

// PoolDetail is a PoolView plus one row per node that has reported the
// pool, for `qrdb volume-pool get`.
type PoolDetail struct {
	PoolView
	NodeReports []NodeReportRow `json:"nodeReports"`
}

// NodeReportRow is one node's report, scoped to a single pool: PoolDetail's
// per-node row.
type NodeReportRow struct {
	NodeID string `json:"nodeId"`
	// State is "ready", "locked", "unavailable", "unmapped" (the node's
	// last report said it does not map the pool) or "no_report" (the
	// report is older than the catalog's lease TTL; Detail, SizeBytes and
	// FreeBytes are zeroed rather than shown stale, per user.md).
	State      string    `json:"state"`
	SizeBytes  int64     `json:"sizeBytes,omitempty"`
	FreeBytes  int64     `json:"freeBytes,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	ReportedAt time.Time `json:"reportedAt,omitempty"`
}

// Node report row states. See NodeReportRow.State.
const (
	NodeStateReady       = "ready"
	NodeStateLocked      = "locked"
	NodeStateUnavailable = "unavailable"
	NodeStateUnmapped    = "unmapped"
	NodeStateNoReport    = "no_report"
)

// CreatePoolRequest is CreatePool's input.
type CreatePoolRequest struct {
	Name string `json:"name"`
	// Provider defaults to "dir" when empty.
	Provider    string `json:"provider,omitempty"`
	Description string `json:"description,omitempty"`
	// CapacityBytes of 0 means derived from health reports (decision D4).
	CapacityBytes int64 `json:"capacityBytes,omitempty"`
	// Overcommit defaults to 1.0 when <= 0. Must be >= 1.0 otherwise.
	Overcommit float64 `json:"overcommit,omitempty"`
}

// UpdatePoolRequest is UpdatePool's input. A nil field leaves that
// property unchanged; Provider is immutable and has no field here.
type UpdatePoolRequest struct {
	Description *string `json:"description,omitempty"`
	// CapacityBytes of a non-nil, zero value returns the pool to the
	// derived capacity (decision D4).
	CapacityBytes *int64   `json:"capacityBytes,omitempty"`
	Overcommit    *float64 `json:"overcommit,omitempty"`
}

// AssignmentPage is one page of ListAssignments, in ascending tenant-id
// order, following the same paging contract as tenant.DeletedTenantsPage:
// NextPageToken is opaque, empty on the last page, and resumes strictly
// after the tenant id it names.
type AssignmentPage struct {
	Assignments   []Assignment `json:"assignments"`
	NextPageToken string       `json:"next_page_token,omitempty"`
}

// Move is the move-journal record persisted at MoveKey(TenantID) (decision
// Q5, docs/decisions/volume-pool-tenant-moves.md). Catalog.AdmitMove writes
// it in state MoveStateAdmitted (MoveTenant is its one caller), the move
// reconciler advances it step by step, and GetMove reads it.
type Move struct {
	TenantID     string   `json:"tenantId"`
	FromPool     string   `json:"fromPool"`
	ToPool       string   `json:"toPool"`
	State        string   `json:"state"`
	NodesCopied  []string `json:"nodesCopied,omitempty"`
	NodesPending []string `json:"nodesPending,omitempty"`
	// StepNode is the node granted the current step: at most one replica
	// is offline for a move at a time (decision Q1 B).
	StepNode string `json:"stepNode,omitempty"`
	// StepAttempts counts the failed attempts of StepNode's step. A copy
	// step that waits on a sealed node or an unavailable destination pool
	// (Catalog.WaitMoveStep) counts no attempt.
	StepAttempts int `json:"stepAttempts,omitempty"`
	// StepSettling reports that StepNode's copy or abort step is recorded
	// (RecordMoveStep, RecordAbortStep) but the node has not yet settled
	// it: reopened its stores and caught up (copy), or reopened the source
	// and removed the destination (abort). The node keeps the step, so no
	// other node is granted one and the journal survives, until
	// ReleaseMoveStep records the settle durably.
	StepSettling bool `json:"stepSettling,omitempty"`
	// StepCopied is, for a settling abort step, whether StepNode had been
	// copied: its settle reopens the source and removes the destination.
	StepCopied bool   `json:"stepCopied,omitempty"`
	Error      string `json:"error,omitempty"`
	// CancelRequested reports an operator cancel that arrived while
	// StepNode held a copy step: the step keeps its holder, which awaits
	// its copy; CompleteMoveStep or FailMoveStep then turns the move
	// aborting with the step's real copied state.
	CancelRequested bool `json:"cancelRequested,omitempty"`
	// ReservedBytes is the reservation taken on ToPool at admit: the
	// tenant's Assignment.ReservedBytes at that moment. A later abort
	// releases it; cut over keeps it as the tenant's reservation.
	ReservedBytes int64 `json:"reservedBytes"`
	// NodesRetired is every node of NodesCopied that removed its source
	// copy after cut over (decision Q7 A). NodesCopied keeps its meaning.
	NodesRetired []string `json:"nodesRetired,omitempty"`
	// SourceReservedBytes is the source assignment's ReservedBytes,
	// recorded at cut over and released from FromPool once every node
	// retired its source.
	SourceReservedBytes int64 `json:"sourceReservedBytes,omitempty"`
	// TenantRecorded reports that the tenant record names ToPool (the
	// wired MoveCutoverRecorder ran after cut over); retire waits on it.
	TenantRecorded bool `json:"tenantRecorded,omitempty"`
	// EncryptionDropped reports a move from a Lockable pool to a
	// non-Lockable one, admitted only with the operator's audited
	// allow_unencrypted_destination flag (decision Q9, ruling 1234).
	EncryptionDropped bool `json:"encryptionDropped,omitempty"`
	// AdmittedAt is when AdmitMove wrote the journal.
	AdmittedAt time.Time `json:"admittedAt"`
	// UpdatedAt is when the journal last changed state or step.
	UpdatedAt time.Time `json:"updatedAt,omitempty"`
}

// MoveStateAdmitted is the state AdmitMove writes: the destination is
// reserved and every replica node is pending; no step is granted yet.
const MoveStateAdmitted = "admitted"

// MoveStateCopying is a move with a node step granted or between steps.
const MoveStateCopying = "copying"

// MoveStateCopied is a move with no node pending: ready for cut over.
const MoveStateCopied = "copied"

// MoveStateCutover is a move past its commit point (Catalog.CutOverMove):
// the assignment names ToPool and the move only goes forward, retiring
// each node's source copy (decision Q7 A).
const MoveStateCutover = "cutover"

// MoveStateAborting is a move rolled back before cut over, because a node
// step failed its attempts or the operator cancelled it (decision Q8 A):
// abort steps remove the destination copies one node at a time, then the
// destination reservation is released and the journal deleted.
const MoveStateAborting = "aborting"

// The phases of a MoveStep.
const (
	// MoveStepPhaseCopy copies the tenant to the destination on one node.
	MoveStepPhaseCopy = "copy"
	// MoveStepPhaseAbort removes the destination copy on one node.
	MoveStepPhaseAbort = "abort"
	// MoveStepPhaseRetire removes the source copy on one node after cut
	// over.
	MoveStepPhaseRetire = "retire"
)

// DefaultMoveStepAttempts bounds the attempts of one node's step before the
// move aborts (decision Q6 A's bounded retry).
const DefaultMoveStepAttempts = 3

// MoveAdmitRequest is the input to Catalog.AdmitMove.
type MoveAdmitRequest struct {
	// TenantID is the tenant to move.
	TenantID string
	// ToPool is the destination pool.
	ToPool string
	// ReplicaNodes is every node holding a replica of the tenant, supplied
	// by the caller; each must report ToPool ready (decision Q3).
	ReplicaNodes []string
	// AllowEncryptionDrop admits a Lockable-to-non-Lockable move (decision
	// Q9, ruling 1234). Only Catalog.MoveTenant sets it, after the drop was
	// audited; without it AdmitMove refuses the downgrade with
	// *MoveToUnencryptedPoolError. It requires AuditedFromPool.
	AllowEncryptionDrop bool
	// AuditedFromPool is the source pool the start audit read; required
	// with AllowEncryptionDrop. AdmitMove refuses with *MoveConflictError
	// when the tenant's pool is no longer this one.
	AuditedFromPool string
}

// MoveTenantRequest is the operator's request to move a tenant between
// pools ("The move, phase by phase" step 1).
type MoveTenantRequest struct {
	// TenantID is the tenant to move.
	TenantID string
	// ToPool is the destination pool.
	ToPool string
	// AllowUnencryptedDestination is the operator's explicit
	// allow_unencrypted_destination flag (decision Q9, ruling 1234): it
	// permits a move from a Lockable pool to a non-Lockable one, which
	// drops the tenant's at-rest encryption. The drop is audited fail-closed
	// through the wired MoveStartAuditor; without one it is refused.
	AllowUnencryptedDestination bool
}

// MoveStartFacts is what Catalog.MoveTenant read before admitting a move
// and hands its MoveStartAuditor (decision Q9, ruling 1234).
type MoveStartFacts struct {
	// FromPool is the tenant's pool when the start was read; empty when
	// the request does not carry allow_unencrypted_destination.
	FromPool string
	// EncryptionDropped reports that the move goes from a Lockable pool to
	// a non-Lockable one under the operator's flag: the auditor records the
	// drop fail-closed before anything is admitted.
	EncryptionDropped bool
}

// MoveAdmission is the tenant layer's half of a move's admit step ("The
// move, phase by phase" step 1): the tenant exists, is a volume or raft
// tenant, and is entitled to req.ToPool. It returns every node holding a
// replica of the tenant, as the decimal node IDs node reports are keyed by.
// pkg/volume cannot import pkg/tenant, so the tenant layer implements it and
// the composition sets it with Catalog.SetMoveAdmission.
type MoveAdmission interface {
	AdmitTenantMove(ctx context.Context, req MoveTenantRequest) (replicaNodes []string, err error)
}

// MoveStartAuditor audits the start of a tenant move ("The move, phase by
// phase" step 1). BeginMoveStart is called before anything is admitted: an error
// refuses the start and nothing is admitted. Otherwise settle is called
// exactly once with Catalog.AdmitMove's answer. facts tells it whether the
// move drops the tenant's encryption (decision Q9, ruling 1234): such a
// start must be recorded fail-closed, whatever the configured audit policy.
type MoveStartAuditor interface {
	BeginMoveStart(ctx context.Context, req MoveTenantRequest, facts MoveStartFacts) (settle func(*Move, error), err error)
}

// MoveCutoverRecorder is the tenant layer's half of a move's cut over: it
// makes the tenant record name toPool (a record already naming toPool is
// left as is). pkg/volume cannot import pkg/tenant, so the tenant layer
// implements it and the composition sets it with
// Catalog.SetMoveCutoverRecorder. A tenant naming neither pool returns
// *MoveConflictError.
type MoveCutoverRecorder interface {
	RecordTenantPoolMoved(ctx context.Context, tenantID, fromPool, toPool string) error
}

// MoveStep is one node's step of a tenant move, as the move reconciler hands
// it to a MoveStepRunner. Attempt is 1-based.
type MoveStep struct {
	TenantID string
	NodeID   string
	FromPool string
	ToPool   string
	Attempt  int
	// Phase is MoveStepPhaseCopy, MoveStepPhaseAbort or
	// MoveStepPhaseRetire.
	Phase string
	// Copied, on an abort step, reports that the node had finished its
	// copy step: its source is stale and must be made authoritative again
	// before the destination copy goes.
	Copied bool
}

// MoveStepRunner runs one node's step of a tenant move on that node
// ("The move, phase by phase" and "Failure and rollback",
// docs/decisions/volume-pool-tenant-moves.md). A copy step closes the
// tenant's stores there, copies, verifies, reopens from the destination
// and catches up; an abort step removes the destination copy (after making
// the source authoritative again when Copied); a retire step removes the
// source copy. A nil error completes the step; any error counts as one
// failed attempt. seal.MoveStepRunner is the node-side implementation.
type MoveStepRunner interface {
	RunMoveStep(ctx context.Context, step MoveStep) error
}

// Service is the management surface every transport delegates to (REST,
// gRPC, QUIC, Unix, MCP, embedded -- see docs/volume-pools/api.md).
//
// MoveTenant admits a tenant move through the wired MoveAdmission and
// Catalog.AdmitMove (and audits its start through the wired
// MoveStartAuditor); GetMove reads the move journal.
type Service interface {
	ListPools(ctx context.Context) ([]PoolView, error)
	GetPool(ctx context.Context, name string) (*PoolDetail, error)
	CreatePool(ctx context.Context, req CreatePoolRequest) (*Pool, error)
	UpdatePool(ctx context.Context, name string, req UpdatePoolRequest) (*Pool, error)
	DeletePool(ctx context.Context, name string) error
	ListAssignments(ctx context.Context, pool, pageToken string, pageSize int) (*AssignmentPage, error)
	MoveTenant(ctx context.Context, req MoveTenantRequest) (*Move, error)
	GetMove(ctx context.Context, tenantID string) (*Move, error)
	CancelMove(ctx context.Context, tenantID string) (*Move, error)
}

// Allocator is the narrow seam pkg/tenant (placing a tenant at create time)
// and pkg/seal's BarrierRegistry (resolving an already-placed tenant's
// location) depend on, instead of the full management Service -- neither
// package needs to list pools or run move/catalog administration, and
// BarrierRegistry in particular must not import this package's
// Service-level composition. *Catalog satisfies both Service and
// Allocator.
type Allocator interface {
	// Reserve places tenantID on pool, reserving reserveBytes of its
	// capacity, and returns the resulting Assignment. It is idempotent
	// per invariant 3: a tenantID that already has an Assignment for
	// pool returns that Assignment unchanged rather than reserving again;
	// one that already has an Assignment for a DIFFERENT pool is refused
	// with *TenantAlreadyAssignedError.
	Reserve(ctx context.Context, tenantID, pool, path string, reserveBytes int64) (*Assignment, error)

	// CheckReserve reports, writing nothing, whether Reserve would succeed
	// with these arguments now, returning the error it would refuse with:
	// the same path, tenant, pool-record and capacity checks. It is the
	// read-only admission a caller runs before committing a change whose
	// later step reserves (seal.BarrierRegistry.AdmitBarrierRegistration),
	// so every allocator offers it. A tenant already placed on pool passes,
	// as Reserve returns its Assignment unchanged.
	CheckReserve(ctx context.Context, tenantID, pool, path string, reserveBytes int64) error

	// Resolve returns tenantID's current Assignment. Returns
	// *AssignmentNotFoundError when the tenant has none.
	Resolve(ctx context.Context, tenantID string) (*Assignment, error)

	// Release releases tenantID's reservation and removes its Assignment,
	// atomically with each other (invariant 4). A tenant with no
	// Assignment is left exactly as is: nil error, nothing changes.
	Release(ctx context.Context, tenantID string) error

	// ListAll returns every tenant's Assignment, for the boot-time
	// restore walk (seal.BarrierRegistry.RestoreVolumeTenants). Unlike
	// Service.ListAssignments it is unpaginated: an internal caller that
	// must see everything to decide what to re-register has no use for
	// a page token.
	ListAll(ctx context.Context) ([]Assignment, error)

	// AdjustReservation changes tenantID's ReservedBytes to newBytes,
	// crediting or debiting the DELTA against its pool's own
	// ReservedBytes atomically with the Assignment update (invariant 4,
	// the same atomicity Release's reservation/Assignment pair keeps).
	// An increase is checked against the pool's capacity exactly as
	// Reserve checks a new reservation, refusing with
	// *PoolCapacityExceededError if it would not fit; a decrease is
	// never refused. Returns *AssignmentNotFoundError when tenantID has
	// no Assignment -- this adjusts an EXISTING reservation, it does not
	// create one.
	AdjustReservation(ctx context.Context, tenantID string, newBytes int64) (*Assignment, error)
}
