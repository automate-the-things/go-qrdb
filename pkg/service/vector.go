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

// Package service provides the unified service facade for qrdb.
// This file implements the VectorService interface.
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	api "github.com/jeremyhahn/go-qrdb/pkg/api"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
	vectorindex "github.com/jeremyhahn/go-qrdb/pkg/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/vector/hnsw"
)

// VectorShardID is the default shard ID for vector operations.
// Shard 1 is used for KV operations, Shard 2 is for vectors.
const VectorShardID uint64 = 2

// vectorService is the concrete implementation of VectorService.
// It orchestrates vector storage, HNSW indexing, and metadata operations.
type vectorService struct {
	storage      vector.Storage
	raftNode     interfaces.RaftNode
	featureGates FeatureGatedHost // cluster feature gates; nil reads the raft node's
	applyHost    Host             // set by WithVectorApplyHost: storage is NewHostVectorStorage over it
	applyShardID uint64           // the shard applyHost applies vector commands on
	shardID      uint64
	nodeID       string
	hnswIndexes  map[string]interfaces.HNSWIndex // Map scoped-namespace -> HNSW index
	indexFactory interfaces.HNSWIndexFactory     // Factory for creating HNSW indexes
	logger       interfaces.Logger
	metrics      *vectorServiceMetrics
	mu           sync.RWMutex
	// writeMu serializes each vector write with its live HNSW index update,
	// so the index applies writes of an ID in the order storage (or the
	// Raft log) took them; it also makes an upsert's existence check and
	// write one step.
	writeMu        sync.Mutex
	closed         bool
	indexMu        sync.RWMutex
	rebuildJobs    map[string]*RebuildJobState
	compactionJobs map[string]*CompactionJobState
	jobMu          sync.RWMutex

	// bgCtx is the context of the asynchronous jobs (an async compaction
	// or index rebuild) the service runs on its own behalf after the
	// request that started them has returned; Close cancels it through
	// bgCancel and waits on bg until every such job has stopped, so none
	// of them touches storage its owner closes next. A job is added to bg
	// only under mu while closed is false (see startBackground), so no Add
	// races Close's Wait.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	bg       sync.WaitGroup

	// policyReader resolves the cluster-wide isolation floor for
	// validateTenantCreate (reject create when no tenant is in context).
	// Held atomically so it can be wired after construction -- the tenant
	// service this normally points at is not always built yet when the
	// vector service is (see SetClusterIsolationPolicyReader) -- without
	// racing a create in flight. Nil means no requirement, matching this
	// service's behavior before the cluster isolation policy existed.
	policyReader atomic.Pointer[clusterIsolationPolicyReaderBox]

	// nsLocksMu guards nsLocks, the per-composite-namespace lock registry
	// backing LockVectorNamespaceWrite/LockVectorNamespaceReclaim. Vector
	// writes are not Raft proposals (see pkg/server/drop_fence.go), so
	// nothing makes a drop's reclamation of a namespace atomic with a write
	// already in flight against it except this lock: a write holds its
	// namespace's lock, shared, across its drop-fence check and the storage
	// call that follows, and reclamation holds the same lock, exclusive,
	// across the delete -- so a write the check let through always finishes
	// before reclamation can start, and a write arriving after reclamation
	// has started waits for it and then sees the check refuse it.
	nsLocksMu sync.Mutex
	nsLocks   map[string]*sync.RWMutex
}

// clusterIsolationPolicyReaderBox boxes a tenant.ClusterIsolationPolicyReader
// for atomic storage (an interface value is two words and is not itself safe
// to store in an atomic.Pointer).
type clusterIsolationPolicyReaderBox struct {
	reader tenant.ClusterIsolationPolicyReader
}

// VectorNamespaceLocker serializes a vector namespace's writes against
// reclamation of that namespace. pkg/server's namespaced vector view holds
// the write lock across its drop-fence check and the write that follows;
// KeyspaceReclaimService holds the reclaim lock, exclusive, across deleting
// the namespace. See the nsLocks field comment on vectorService.
type VectorNamespaceLocker interface {
	// LockVectorNamespaceWrite acquires namespace's lock for a write and
	// returns the function that releases it.
	LockVectorNamespaceWrite(namespace string) (unlock func())

	// LockVectorNamespaceReclaim acquires namespace's lock exclusively for
	// reclamation and returns the function that releases it.
	LockVectorNamespaceReclaim(namespace string) (unlock func())
}

// Compile-time interface check.
var _ VectorNamespaceLocker = (*vectorService)(nil)

// namespaceLock returns the lock registered for namespace, creating one if
// none exists yet.
func (v *vectorService) namespaceLock(namespace string) *sync.RWMutex {
	v.nsLocksMu.Lock()
	defer v.nsLocksMu.Unlock()
	if v.nsLocks == nil {
		v.nsLocks = make(map[string]*sync.RWMutex)
	}
	lock, ok := v.nsLocks[namespace]
	if !ok {
		lock = &sync.RWMutex{}
		v.nsLocks[namespace] = lock
	}
	return lock
}

// LockVectorNamespaceWrite acquires namespace's lock for a write.
func (v *vectorService) LockVectorNamespaceWrite(namespace string) (unlock func()) {
	lock := v.namespaceLock(namespace)
	lock.RLock()
	return lock.RUnlock
}

// LockVectorNamespaceReclaim acquires namespace's lock exclusively for
// reclamation.
func (v *vectorService) LockVectorNamespaceReclaim(namespace string) (unlock func()) {
	lock := v.namespaceLock(namespace)
	lock.Lock()
	return lock.Unlock
}

// namespaceSep is the single-byte separator used to join a tenant ID and a
// logical namespace name into a physical storage key. Unit Separator (0x1f)
// cannot appear in a valid namespace name, which follows DNS label rules.
const namespaceSep = "\x1f"

// vectorServiceMetrics holds Prometheus metrics for vector operations.
type vectorServiceMetrics struct {
	namespacesCreated *metrics.Counter
	namespacesDeleted *metrics.Counter
	vectorsUpserted   *metrics.Counter
	vectorsDeleted    *metrics.Counter
	searchesPerformed *metrics.Counter
	operationDuration *metrics.HistogramVec
	operationErrors   *metrics.CounterVec
	indexSizeBytes    *metrics.GaugeVec
	vectorCount       *metrics.GaugeVec
}

// RebuildJobState tracks the state of an index rebuild job.
type RebuildJobState struct {
	JobID            string
	Namespace        string
	InProgress       bool
	VectorsProcessed uint64
	TotalVectors     uint64
	StartedAt        time.Time
	CompletedAt      *time.Time
	Error            error
	mu               sync.RWMutex
}

// CompactionJobState tracks the state of a compaction job.
type CompactionJobState struct {
	OperationID    string
	Namespace      string
	InProgress     bool
	BytesCompacted int64
	TotalBytes     int64
	StartedAt      time.Time
	CompletedAt    *time.Time
	Error          error
	mu             sync.RWMutex
}

// VectorServiceOption is a functional option for configuring the vector service.
type VectorServiceOption func(*vectorService)

// WithRaftNode sets the Raft node for distributed consensus.
func WithRaftNode(raftNode interfaces.RaftNode) VectorServiceOption {
	return func(v *vectorService) {
		v.raftNode = raftNode
	}
}

// WithFeatureGates sets the cluster feature gates the service consults before
// it writes a record value older binaries cannot read (checkGeometryFeature).
// A node whose vector store is not replicated through a raft node passes its
// host here; without it the service asks its raft node, and with neither it
// refuses nothing.
func WithFeatureGates(gates FeatureGatedHost) VectorServiceOption {
	return func(v *vectorService) {
		v.featureGates = gates
	}
}

// WithVectorApplyHost makes the service's storage NewHostVectorStorage over
// host: every write is an OpVector* command in host's apply batch on
// shardID, and every read an engine lookup through host. NewVectorService
// must then be given a nil storage. When host implements FeatureGatedHost
// and no WithFeatureGates was given, it also serves as the feature gates.
func WithVectorApplyHost(host Host, shardID uint64) VectorServiceOption {
	return func(v *vectorService) {
		v.applyHost = host
		v.applyShardID = shardID
	}
}

// WithVectorShardID sets the shard ID for vector operations.
func WithVectorShardID(shardID uint64) VectorServiceOption {
	return func(v *vectorService) {
		v.shardID = shardID
	}
}

// WithNodeID sets the node ID for Raft commands.
func WithNodeID(nodeID string) VectorServiceOption {
	return func(v *vectorService) {
		v.nodeID = nodeID
	}
}

// WithHNSWIndexFactory sets a custom factory for creating HNSW indexes.
// This is useful for dependency injection and testing.
func WithHNSWIndexFactory(factory interfaces.HNSWIndexFactory) VectorServiceOption {
	return func(v *vectorService) {
		v.indexFactory = factory
	}
}

// WithClusterIsolationPolicyReader wires the reader validateTenantCreate
// consults to decide whether CreateNamespace must refuse a request that
// carries no tenant ID in the context (i.e. the caller is operating as the
// system tenant): refused when the reader answers
// tenant.ClusterIsolationPolicyStrict, allowed otherwise, including when r is
// nil. See docs/multi-tenancy/architecture.md "The isolation policy".
func WithClusterIsolationPolicyReader(r tenant.ClusterIsolationPolicyReader) VectorServiceOption {
	return func(v *vectorService) {
		v.SetClusterIsolationPolicyReader(r)
	}
}

// SetClusterIsolationPolicyReader wires (or re-wires) the reader
// validateTenantCreate consults, safe to call while the service is serving
// requests. A nil reader unwires it, restoring "no requirement".
func (v *vectorService) SetClusterIsolationPolicyReader(r tenant.ClusterIsolationPolicyReader) {
	if r == nil {
		v.policyReader.Store(nil)
		return
	}
	v.policyReader.Store(&clusterIsolationPolicyReaderBox{reader: r})
}

// =============================================================================
// Tenant Namespace Scoping
// =============================================================================

// scopedNamespace converts a logical namespace name and a tenant ID into a
// physical storage key. The format is:
//
//	tenantID + "\x1f" + logical
//
// The system tenant ("system") and the empty string are both mapped to the
// empty-segment form "\x1f" + logical so that the system namespace is stable
// and distinct from any user-created tenant.
func scopedNamespace(tenantID, logical string) string {
	if tenantid.IsSystem(tenantID) {
		return namespaceSep + logical
	}
	return tenantID + namespaceSep + logical
}

// unscopedNamespace splits a physical storage key produced by scopedNamespace
// into its constituent tenant ID and logical name. The system namespace
// ("\x1f" + logical) returns tenantid.System as the tenant.
func unscopedNamespace(physical string) (tenantID, logical string) {
	for i := 0; i < len(physical); i++ {
		if physical[i] == namespaceSep[0] {
			prefix := physical[:i]
			if prefix == "" {
				tenantID = tenantid.System
			} else {
				tenantID = prefix
			}
			logical = physical[i+1:]
			return
		}
	}
	// No separator found — treat as a legacy unscoped name owned by system.
	return tenantid.System, physical
}

// scopedFromContext returns the physical namespace key for the given logical
// namespace name, deriving the tenant from the provided context.
func scopedFromContext(ctx context.Context, logical string) string {
	return scopedNamespace(tenant.FromContext(ctx), logical)
}

// namespaceMetricLabels returns Prometheus label values for the two GaugeVecs
// (vectorCount, indexSizeBytes) keyed by a physical (scoped) namespace name.
// The "namespace" label carries the logical name (control-byte-free, tenant
// prefix stripped) and "tenant" carries the owner tenant ID.
//
// This ensures no \x1f byte or other control character appears in emitted
// label values, and prevents cross-tenant namespace name leakage on /metrics.
func namespaceMetricLabels(physical string) prometheus.Labels {
	tenantID, logical := unscopedNamespace(physical)
	return prometheus.Labels{
		"namespace": logical,
		"tenant":    tenantID,
	}
}

// parseDistanceMetric resolves a namespace's stored or requested distance
// metric through hnsw.ParseDistanceMetric, the one name table. It is the
// single place every index in this file -- created, reloaded at
// construction, lazily rebuilt or rebuilt on request -- derives its metric
// from, so a namespace's configured metric cannot drift between those paths.
// An empty name is L2, matching a namespace created before this field
// existed; a name the index layer does not implement is an
// *UnknownDistanceMetricError.
func parseDistanceMetric(metric string) (hnsw.DistanceMetric, error) {
	m, err := hnsw.ParseDistanceMetric(metric)
	if err != nil {
		return 0, &UnknownDistanceMetricError{Metric: metric}
	}
	return m, nil
}

// newNamespaceIndex builds the empty in-memory index a namespace's stored
// configuration names: HNSW directly, FLAT and IVF through the live-index
// path. It is the one constructor behind every index this service holds, so a
// namespace is searched by the index type, metric and parameters it was
// created with however its index came to be built. indexConfig, when
// non-nil, replaces info.IndexConfig (a rebuild may retune the index).
func (v *vectorService) newNamespaceIndex(info *vector.NamespaceInfo, indexConfig map[string]string) (interfaces.HNSWIndex, error) {
	metric, indexType, err := parseNamespaceGeometry(info.DistanceMetric, info.IndexType)
	if err != nil {
		return nil, err
	}
	if indexConfig == nil {
		indexConfig = info.IndexConfig
	}
	if liveType, ok := liveIndexTypes[indexType]; ok {
		return newLiveNamespaceIndex(info, liveType, metric, indexConfig)
	}
	config := &hnsw.Config{
		M:              16,
		MMax:           32,
		EfConstruction: 200,
		EfSearch:       50,
		DistanceMetric: metric,
	}
	v.applyHNSWParams(config, indexConfig)
	index, err := hnsw.NewHNSWIndex(config)
	if err != nil {
		return nil, err
	}
	return hnsw.NewIndexAdapter(index), nil
}

// applyHNSWParams overlays the HNSW parameters named in params onto config.
// A parameter that does not parse is logged and left at its default; a
// parsed m also sets MMax to twice it.
func (v *vectorService) applyHNSWParams(config *hnsw.Config, params map[string]string) {
	if err := vectorindex.ApplyHNSWParams(config, params); err != nil {
		v.logger.WithFields(map[string]interface{}{
			"error": err,
		}).Warn("failed to parse index parameter")
	}
}

// NewVectorService creates a new vector service implementation.
func NewVectorService(
	storage vector.Storage,
	logger interfaces.Logger,
	opts ...VectorServiceOption,
) (VectorService, error) {
	if logger == nil {
		return nil, &api.RequiredFieldError{Field: "logger"}
	}

	svc := &vectorService{
		storage:        storage,
		shardID:        VectorShardID, // Default to shard 2 for vectors
		hnswIndexes:    make(map[string]interfaces.HNSWIndex),
		logger:         logger.WithField("component", "vector_service"),
		rebuildJobs:    make(map[string]*RebuildJobState),
		compactionJobs: make(map[string]*CompactionJobState),
	}
	svc.bgCtx, svc.bgCancel = context.WithCancel(context.Background())

	// Apply functional options
	for _, opt := range opts {
		opt(svc)
	}
	switch {
	case svc.applyHost != nil && storage != nil:
		svc.bgCancel()
		return nil, &VectorStorageConflictError{}
	case svc.applyHost != nil:
		svc.storage = NewHostVectorStorage(svc.applyHost, svc.applyShardID)
		if svc.featureGates == nil {
			if gates, ok := svc.applyHost.(FeatureGatedHost); ok {
				svc.featureGates = gates
			}
		}
	case storage == nil:
		svc.bgCancel()
		return nil, &api.RequiredFieldError{Field: "storage"}
	}

	// Initialize metrics
	svc.initMetrics()

	// Load existing namespaces and initialize indexes
	if err := svc.loadNamespaces(); err != nil {
		svc.bgCancel()
		return nil, &VectorOperationError{Op: "load namespaces", Err: err}
	}

	svc.logger.WithFields(map[string]interface{}{
		"shard_id":     svc.shardID,
		"raft_enabled": svc.raftNode != nil,
	}).Info("vector service initialized")

	return svc, nil
}

// The owner of the vector storage closes the service before the storage,
// through this assertion (pkg/server/lifecycle).
var _ io.Closer = (*vectorService)(nil)

// Close refuses every later request with VectorServiceClosedError, cancels
// the asynchronous jobs in flight (async compaction and index rebuild) and
// returns only once each has stopped, so the caller may close the storage
// beneath the service afterwards. It does not close the storage, which the
// service does not own. Every call, including one concurrent with or after
// the first, returns only once the jobs have stopped; Close is otherwise
// idempotent.
func (v *vectorService) Close() error {
	v.mu.Lock()
	v.closed = true
	v.mu.Unlock()

	// Every caller, not only the first, cancels and waits: a concurrent
	// Close that returned while the first was still draining would let its
	// caller tear down storage under a running job. Cancellation is
	// idempotent, and no job is added once closed is set, so concurrent
	// Waits observe the same drain.
	v.bgCancel()
	v.bg.Wait()
	return nil
}

// admit runs access, a step that touches storage, under the service's
// lifecycle read lock, refusing it with VectorServiceClosedError once Close
// has begun. Holding the read lock across access makes Close wait for the
// step to finish. An entry point that delegates to another guarded method
// calls admit only for its own storage step and delegates outside it, so
// the read lock is never acquired recursively.
func (v *vectorService) admit(access func() error) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return &VectorServiceClosedError{}
	}
	return access()
}

// admitIndexRead gates a read served from the in-memory index of namespace
// on the store under it. A service built over an apply host (a
// materialized database's binding store, WithVectorApplyHost) keeps its
// HNSW indexes in memory, so a cached search never reaches the store and
// would answer from a sealed barrier. One engine lookup of the namespace
// through the host runs first: a sealed store refuses it, surfaced as
// *BarrierSealedError, and a dropped namespace answers not-found. A service
// without an apply host (the node's shared vector store) is unchanged.
func (v *vectorService) admitIndexRead(ctx context.Context, namespace string) error {
	if v.applyHost == nil {
		return nil
	}
	if _, err := v.namespaceRecord(ctx, namespace); err != nil {
		return translateVectorSealed(err)
	}
	return nil
}

// namespaceRecordReader is a vector storage that can read a namespace's
// record without counting its vectors; the host-backed storage is one.
type namespaceRecordReader interface {
	NamespaceRecord(ctx context.Context, namespace string) (*vector.NamespaceInfo, error)
}

// namespaceRecord reads namespace's record for a caller that does not
// report the vector count: the write, search and existence-check paths.
// On a storage that counts only on request its VectorCount is zero.
func (v *vectorService) namespaceRecord(ctx context.Context, namespace string) (*vector.NamespaceInfo, error) {
	if r, ok := v.storage.(namespaceRecordReader); ok {
		return r.NamespaceRecord(ctx, namespace)
	}
	return v.storage.GetNamespaceInfo(ctx, namespace)
}

// translateVectorSealed maps a sealed-barrier refusal of the store under a
// vector service to *BarrierSealedError, the typed error every transport maps
// to its sealed status (HTTP 503 / gRPC Unavailable). Any other error is
// returned unchanged.
func translateVectorSealed(err error) error {
	if sealed, ok := errors.AsType[*BarrierSealedError](err); ok {
		return sealed
	}
	if _, ok := errors.AsType[*database.SealedError](err); ok {
		return &BarrierSealedError{}
	}
	// A barrier-encrypted binding store reports the barrier's own sealed
	// error, or the quiesce gate a seal closes, on the read it refuses.
	if errors.Is(err, seal.ErrSealed) || errors.Is(err, quiesce.ErrSealing) {
		return &BarrierSealedError{}
	}
	// A Pebble binding store under a sealed barrier refuses with its own
	// sealed error.
	if _, ok := errors.AsType[*pebble.SealedError](err); ok || errors.Is(err, pebble.ErrBarrierSealed) {
		return &BarrierSealedError{}
	}
	return err
}

// startBackground runs job on its own goroutine under the service's
// background context, which Close cancels and waits for. It refuses with
// VectorServiceClosedError once Close has begun: the closed check and the
// Add happen under the same lock Close takes to set closed, so every Add
// happens before Close's Wait.
func (v *vectorService) startBackground(job func(ctx context.Context)) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return &VectorServiceClosedError{}
	}
	v.bg.Add(1)
	go func() {
		defer v.bg.Done()
		job(v.bgCtx)
	}()
	return nil
}

// initMetrics initializes Prometheus metrics for the vector service.
func (v *vectorService) initMetrics() {
	v.metrics = &vectorServiceMetrics{
		namespacesCreated: metrics.NewCounter(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "namespaces_created_total",
			Help:      "Total number of vector namespaces created",
		}),

		namespacesDeleted: metrics.NewCounter(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "namespaces_deleted_total",
			Help:      "Total number of vector namespaces deleted",
		}),

		vectorsUpserted: metrics.NewCounter(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "vectors_upserted_total",
			Help:      "Total number of vectors upserted",
		}),

		vectorsDeleted: metrics.NewCounter(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "vectors_deleted_total",
			Help:      "Total number of vectors deleted",
		}),

		searchesPerformed: metrics.NewCounter(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "searches_total",
			Help:      "Total number of similarity searches performed",
		}),

		operationDuration: metrics.NewHistogramVec(metrics.HistogramOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "operation_duration_seconds",
			Help:      "Duration of vector operations in seconds",
			Buckets:   []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}, []string{"operation"}),

		operationErrors: metrics.NewCounterVec(metrics.CounterOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "operation_errors_total",
			Help:      "Total errors by operation type",
		}, []string{"operation", "error_type"}),

		indexSizeBytes: metrics.NewGaugeVec(metrics.GaugeOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "index_size_bytes",
			Help:      "Size of HNSW index in bytes, partitioned by logical namespace and tenant",
		}, []string{"namespace", "tenant"}),

		vectorCount: metrics.NewGaugeVec(metrics.GaugeOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "vector_count",
			Help:      "Number of vectors in namespace, partitioned by logical namespace and tenant",
		}, []string{"namespace", "tenant"}),
	}
}

// loadNamespaces loads existing namespaces and initializes HNSW indexes.
// Physical namespace names stored in the backend are already scoped; they are
// used directly as map keys so every index lookup stays consistent.
func (v *vectorService) loadNamespaces() error {
	ctx := context.Background()

	namespaces, err := v.storage.ListNamespaces(ctx)
	if err != nil {
		return err
	}

	v.logger.WithField("count", len(namespaces)).Debug("loading namespaces")

	for _, ns := range namespaces {
		// Build the real index for this namespace -- its configured distance
		// metric and every vector already committed under it -- through the
		// same path a lazy rebuild uses. Pre-registering a blank placeholder
		// here would satisfy ensureHNSWIndex's "already exists" check
		// forever, so a restart would come up with an empty index under the
		// wrong metric and nothing would ever rebuild it (go-qrdb vector
		// restart blocker).
		if _, err := v.ensureHNSWIndex(ctx, ns.Name); err != nil {
			// A namespace this server cannot serve stays unindexed: every
			// operation on it re-reads the record and returns the typed
			// refusal, so the failure reaches callers rather than this log
			// alone, and its data never reads as absent.
			if unsupported, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
				v.logger.WithFields(map[string]interface{}{
					"namespace": ns.Name,
					"field":     unsupported.Field,
					"value":     unsupported.Value,
				}).Error("namespace stores an unsupported geometry; operations on it are refused")
				continue
			}
			v.logger.WithFields(map[string]interface{}{
				"namespace": ns.Name,
				"error":     err,
			}).Warn("failed to build HNSW index for namespace")
			continue
		}

		// Update metrics with logical namespace name and tenant label so
		// that no scoped key (containing \x1f) appears in emitted label values.
		if v.metrics != nil {
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(ns.Name)).Set(float64(ns.VectorCount))
		}
	}

	return nil
}

// ensureHNSWIndex ensures that an HNSW index exists for the given namespace.
func (v *vectorService) ensureHNSWIndex(ctx context.Context, namespace string) (interfaces.HNSWIndex, error) {
	// First check if index already exists
	v.indexMu.RLock()
	index, exists := v.hnswIndexes[namespace]
	v.indexMu.RUnlock()

	if exists {
		// A cached index answers only once the store under it admits the
		// read: a sealed binding store refuses it.
		if err := v.admitIndexRead(ctx, namespace); err != nil {
			return nil, err
		}
		return index, nil
	}

	// Index doesn't exist, check if namespace exists in storage
	info, err := v.namespaceRecord(ctx, namespace)
	if err != nil {
		return nil, translateVectorSealed(err)
	}

	if err := checkStoredGeometry(namespace, info); err != nil {
		return nil, err
	}

	newIndex, err := v.newNamespaceIndex(info, nil)
	if err != nil {
		return nil, &api.OperationFailedError{Operation: "create namespace index", Cause: err}
	}

	// Load all vectors from storage into the index
	vectors, err := v.storage.ScanNamespace(ctx, namespace, nil)
	if err != nil {
		v.logger.WithFields(map[string]interface{}{
			"namespace": namespace,
			"error":     err,
		}).Warn("failed to scan vectors for HNSW index rebuild")
	} else {
		for _, vec := range vectors {
			if err := newIndex.Insert(vec.ID, vec.Embedding); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": namespace,
					"vector_id": vec.ID,
					"error":     err,
				}).Warn("failed to insert vector into HNSW index")
			}
		}
	}

	// Store the index (check again in case another goroutine created it)
	v.indexMu.Lock()
	if existingIndex, exists := v.hnswIndexes[namespace]; exists {
		v.indexMu.Unlock()
		return existingIndex, nil
	}
	v.hnswIndexes[namespace] = newIndex
	v.indexMu.Unlock()

	v.logger.WithFields(map[string]interface{}{
		"namespace": namespace,
		"vectors":   len(vectors),
	}).Info("lazily created index for namespace")

	return newIndex, nil
}

// namespaceSearch returns the k-nearest-neighbour search of namespace.
// Without an apply host it is the service's own HNSW index. With one
// (WithVectorApplyHost) it is the engine-owned index of the replica the
// host reads: every replica updates that index as it applies each
// replicated vector command, so a search on any replica sees writes and
// deletes proposed through any other. A per-service cache would not: an
// apply on another node never reaches it.
func (v *vectorService) namespaceSearch(ctx context.Context, namespace string) (func([]float32, int) ([]*interfaces.HNSWSearchResult, error), error) {
	if v.applyHost == nil {
		index, err := v.ensureHNSWIndex(ctx, namespace)
		if err != nil {
			return nil, err
		}
		return index.Search, nil
	}
	info, err := v.namespaceRecord(ctx, namespace)
	if err != nil {
		return nil, translateVectorSealed(err)
	}
	if err := checkStoredGeometry(namespace, info); err != nil {
		return nil, err
	}
	return func(query []float32, k int) ([]*interfaces.HNSWSearchResult, error) {
		answer, err := v.applyHost.SyncRead(ctx, v.applyShardID,
			VectorSearchQuery{Namespace: hostNamespace(namespace), Query: query, K: k})
		if err != nil {
			return nil, translateVectorSealed(err)
		}
		hits, ok := answer.([]VectorSearchHit)
		if !ok {
			return nil, &HostVectorAnswerError{Query: "vector search", Got: fmt.Sprintf("%T", answer)}
		}
		results := make([]*interfaces.HNSWSearchResult, len(hits))
		for i, h := range hits {
			results[i] = &interfaces.HNSWSearchResult{ID: h.ID, Distance: h.Distance}
		}
		return results, nil
	}, nil
}

// engineIndexCount reads the number of vectors held by the engine-owned
// index of namespace on the replica the apply host reads: the index that
// namespaceSearch searches.
func (v *vectorService) engineIndexCount(ctx context.Context, namespace string) (int64, error) {
	answer, err := v.applyHost.SyncRead(ctx, v.applyShardID, VectorIndexStatsQuery{Namespace: hostNamespace(namespace)})
	if err != nil {
		return 0, translateVectorSealed(err)
	}
	stats, ok := answer.(VectorIndexStats)
	if !ok {
		return 0, &HostVectorAnswerError{Query: "vector index stats", Got: fmt.Sprintf("%T", answer)}
	}
	return stats.Count, nil
}

// =============================================================================
// Tenant Validation Helpers
// =============================================================================

// validateTenantCreate enforces strict isolation on namespace creation.
// When strictTenant is enabled and the context carries the system tenant
// (meaning no explicit tenant was bound), the create is rejected.
func (v *vectorService) validateTenantCreate(ctx context.Context) error {
	if !tenantid.IsSystem(tenant.FromContext(ctx)) {
		return nil
	}
	box := v.policyReader.Load()
	if box == nil {
		return nil
	}
	policy, err := box.reader.ClusterIsolationPolicy(ctx)
	if err != nil {
		return err
	}
	if policy == tenant.ClusterIsolationPolicyStrict {
		return &TenantRequiredError{Op: "CreateNamespace"}
	}
	return nil
}

// filterNamespacesByTenant filters a raw storage namespace list to only
// those belonging to the calling tenant. It unscopess physical names and
// returns logical NamespaceInfo values with the storage Name field set to
// the logical (user-visible) name.
func (v *vectorService) filterNamespacesByTenant(ctx context.Context, namespaces []vector.NamespaceInfo) []vector.NamespaceInfo {
	callerTenant := tenant.FromContext(ctx)
	filtered := make([]vector.NamespaceInfo, 0, len(namespaces))
	for _, ns := range namespaces {
		ownerTenant, logical := unscopedNamespace(ns.Name)
		if ownerTenant != callerTenant {
			continue
		}
		// Rewrite the Name field to the logical (user-visible) form.
		copy := ns
		copy.Name = logical
		filtered = append(filtered, copy)
	}
	return filtered
}

// =============================================================================
// Error Translation
// =============================================================================

// vectorStorageTranslation is one row of vectorStorageErrors: a storage
// sentinel and the typed error it becomes.
type vectorStorageTranslation struct {
	sentinel error
	typed    func(namespace string, id uint64, err error) error
}

// vectorStorageErrors maps each vector-storage sentinel onto the service's
// typed error for it, first match wins. An ORDERED slice, not a map: storage
// wraps its sentinels, a wrapped error can carry more than one, and the answer
// must not depend on map iteration order. The closed store comes first — a
// closed store makes every other refusal moot — then the absences, then the
// input refusals.
var vectorStorageErrors = []vectorStorageTranslation{
	{vector.ErrStorageClosed, func(string, uint64, error) error {
		return &VectorServiceClosedError{}
	}},
	{vector.ErrNamespaceNotFound, func(namespace string, _ uint64, _ error) error {
		return &NamespaceNotFoundError{Namespace: namespace}
	}},
	{vector.ErrVectorNotFound, func(namespace string, id uint64, _ error) error {
		return &VectorNotFoundError{Namespace: namespace, ID: strconv.FormatUint(id, 10)}
	}},
	{vector.ErrNamespaceExists, func(namespace string, _ uint64, _ error) error {
		return &NamespaceExistsError{Namespace: namespace}
	}},
	{vector.ErrInvalidNamespace, invalidVectorFromStorage},
	{vector.ErrInvalidID, invalidVectorFromStorage},
	{vector.ErrInvalidVector, invalidVectorFromStorage},
	{vector.ErrEmptyBatch, invalidVectorFromStorage},
	{vector.ErrBatchTooLarge, invalidVectorFromStorage},
}

// invalidVectorFromStorage reports a request the storage layer refused on its
// merits as the caller's error.
func invalidVectorFromStorage(_ string, _ uint64, err error) error {
	return &InvalidVectorError{Reason: err.Error()}
}

// vectorStorageError translates a vector-storage failure into the service's
// typed vocabulary, so every transport can classify it (go-qrdb#331). A
// missing namespace or vector, a duplicate namespace, a closed store and a
// refused input each get their own type; anything else is the server's fault
// and is reported as a VectorOperationError naming op.
//
// namespace is the caller's LOGICAL namespace, never the tenant-scoped storage
// key, so an error message cannot leak another tenant's key layout.
func vectorStorageError(op, namespace string, id uint64, err error) error {
	if sealed, ok := errors.AsType[*BarrierSealedError](translateVectorSealed(err)); ok {
		return sealed
	}
	for _, row := range vectorStorageErrors {
		if errors.Is(err, row.sentinel) {
			return row.typed(namespace, id, err)
		}
	}
	return &VectorOperationError{Op: op, Err: err}
}

// =============================================================================
// Raft Proposal Helpers
// =============================================================================

// proposeToRaft proposes a vector command to Raft for consensus.
func (v *vectorService) proposeToRaft(ctx context.Context, cmd *statemachine.VectorCommand) error {
	return v.proposeToRaftResult(ctx, cmd, nil)
}

// proposeToRaftResult is proposeToRaft that also stores the accepted
// state-machine result in out (when out is non-nil), for a caller that reads
// what the apply reported, such as whether an upsert created the vector.
func (v *vectorService) proposeToRaftResult(ctx context.Context, cmd *statemachine.VectorCommand, out *sm.Result) error {
	if v.raftNode == nil {
		return nil
	}

	cmdBytes, err := cmd.Encode()
	if err != nil {
		return &EncodeRequestError{Err: err}
	}

	result, err := v.raftNode.SyncPropose(ctx, v.shardID, cmdBytes)
	if err != nil {
		return translateProposeError(err)
	}

	// A proposal that Raft accepted can still have been REFUSED by the state
	// machine. Since go-qrdb#129, an operation the state machine does not
	// implement is reported in Result.Data instead of being returned as an
	// Apply error — returning it tripped the shard's circuit breaker and cost
	// the cluster the shard. That fix means a discarded Result is now a
	// fail-open: the refusal would be read as a successful write, and the
	// caller would go on believing a vector was stored that never was. Every
	// other propose path in this package already checks.
	// interfaces.RaftNode types the result as interface{}, so the concrete
	// sm.Result has to be recovered before the refusal can be decoded.
	//
	// A value of any other dynamic type is refused rather than skipped. Passing
	// it through would mean reporting a stored vector on the strength of a
	// result this code could not read — the same fail-open in a new place, and
	// a harder one to see, since it would depend on which RaftNode
	// implementation happened to be wired in. Not being able to check an
	// outcome is not evidence that the outcome was good.
	smResult, ok := result.(sm.Result)
	if !ok {
		return &VectorOperationError{Op: fmt.Sprintf("raft proposal (result type %T carries no readable state-machine outcome)", result)}
	}
	if resultErr := checkResultError(smResult); resultErr != nil {
		return resultErr
	}
	if out != nil {
		*out = smResult
	}

	return nil
}

// =============================================================================
// Namespace Management
// =============================================================================

// CreateNamespace creates a new vector namespace with specified dimensions.
func (v *vectorService) CreateNamespace(ctx context.Context, req *CreateNamespaceRequest) (*CreateNamespaceResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("create_namespace").Observe(time.Since(start).Seconds())
		}
	}()

	// Validate request
	if err := v.validateCreateNamespaceRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "invalid_input").Inc()
		}
		return nil, err
	}

	// Enforce strict tenant isolation before acquiring any locks.
	if err := v.validateTenantCreate(ctx); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "tenant_required").Inc()
		}
		return nil, err
	}

	// Compute the physical (scoped) namespace key for this tenant.
	scoped := scopedFromContext(ctx, req.Namespace)
	tenantID := tenant.FromContext(ctx)

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	// Check if namespace already exists under this tenant's scoped key.
	existingInfo, err := v.namespaceRecord(ctx, scoped)
	if err == nil && existingInfo != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "already_exists").Inc()
		}
		return nil, &NamespaceExistsError{Namespace: req.Namespace}
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"scoped":    scoped,
		"tenant":    tenantID,
		"dimension": req.Dimension,
	}).Debug("creating namespace")

	// Propose to Raft if enabled
	if v.raftNode != nil {
		distMetric := req.DistanceMetric
		if distMetric == "" {
			distMetric = "L2"
		}

		indexType := req.IndexType
		if indexType == "" {
			indexType = "HNSW"
		}

		nsMeta := make(map[string]string)
		if req.Metadata != nil {
			for k, val := range req.Metadata {
				nsMeta[k] = fmt.Sprintf("%v", val)
			}
		}

		cmd := statemachine.NewCreateNamespaceCommandFull(&statemachine.NamespaceConfig{
			Namespace:      scoped,
			Dimension:      req.Dimension,
			DistanceMetric: distMetric,
			IndexType:      indexType,
			IndexParams:    req.IndexConfig,
			Metadata:       nsMeta,
			NodeID:         v.nodeID,
		})

		if err := v.proposeToRaft(ctx, cmd); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("create_namespace", "raft_error").Inc()
			}
			return nil, err
		}

		if v.metrics != nil {
			v.metrics.namespacesCreated.Inc()
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Set(0)
		}

		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"tenant":    tenantID,
		}).Info("namespace created successfully via Raft")

		return &CreateNamespaceResponse{
			Namespace: req.Namespace,
			Dimension: req.Dimension,
			Timestamp: time.Now().UnixNano(),
			Success:   true,
		}, nil
	}

	// Non-Raft mode: Apply to local storage directly
	storageMetadata := make(map[string]string)
	if req.Metadata != nil {
		for k, val := range req.Metadata {
			storageMetadata[k] = fmt.Sprintf("%v", val)
		}
	}

	distanceMetric := req.DistanceMetric
	if distanceMetric == "" {
		distanceMetric = "L2"
	}

	indexType := req.IndexType
	if indexType == "" {
		indexType = "HNSW"
	}

	info := &vector.NamespaceInfo{
		Name:           scoped,
		TenantID:       tenantID,
		Dimension:      req.Dimension,
		VectorCount:    0,
		DistanceMetric: distanceMetric,
		IndexType:      indexType,
		IndexConfig:    req.IndexConfig,
		Metadata:       storageMetadata,
		CreatedAt:      time.Now().UnixNano(),
		UpdatedAt:      time.Now().UnixNano(),
	}

	if err := v.storage.CreateNamespace(ctx, info); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "storage_error").Inc()
		}
		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"scoped":    scoped,
			"error":     err,
		}).Error("failed to create namespace")
		return nil, vectorStorageError("create namespace", req.Namespace, 0, err)
	}

	// Initialize the namespace's index keyed by the scoped name, under the
	// metric and parameters this namespace was actually created with -- not
	// hardcoded ones, which would make every non-L2 namespace searchable
	// only under the wrong metric from the moment it was created.
	index, err := v.newNamespaceIndex(info, nil)
	if err != nil {
		_ = v.storage.DeleteNamespace(ctx, scoped)
		return nil, &VectorOperationError{Op: "create namespace index", Err: err}
	}

	v.indexMu.Lock()
	v.hnswIndexes[scoped] = index
	v.indexMu.Unlock()

	if v.metrics != nil {
		v.metrics.namespacesCreated.Inc()
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Set(0)
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"tenant":    tenantID,
	}).Info("namespace created successfully")

	return &CreateNamespaceResponse{
		Namespace: req.Namespace,
		Dimension: req.Dimension,
		Timestamp: time.Now().UnixNano(),
		Success:   true,
	}, nil
}

// UpdateNamespace changes a namespace's index parameters and metadata in place,
// merging each key of the request over the stored value, and keeps every
// vector. A dimension cannot change in place: a request naming a different
// one is refused with DimensionMismatchError.
func (v *vectorService) UpdateNamespace(ctx context.Context, req *UpdateNamespaceRequest) (*UpdateNamespaceResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("update_namespace").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateUpdateNamespaceRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("update_namespace", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	info, err := v.namespaceRecord(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("update_namespace", "not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}
	if req.Dimension != 0 && req.Dimension != info.Dimension {
		if v.metrics != nil {
			v.metrics.operationErrors.With("update_namespace", "dimension_mismatch").Inc()
		}
		return nil, &DimensionMismatchError{Expected: int(info.Dimension), Actual: int(req.Dimension)}
	}

	metadata := convertToStringMap(req.Metadata)
	now := time.Now().UnixNano()
	update, requiresRebuild := vector.MergeNamespaceUpdate(info, req.IndexConfig, metadata, now)

	v.logger.WithFields(map[string]interface{}{
		"namespace":        req.Namespace,
		"scoped":           scoped,
		"requires_rebuild": requiresRebuild,
	}).Debug("updating namespace")

	if v.raftNode != nil {
		cmd := statemachine.NewUpdateNamespaceCommand(scoped, req.IndexConfig, req.Metadata, v.nodeID)
		cmd.Dimension = req.Dimension
		if err := v.proposeToRaft(ctx, cmd); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("update_namespace", "raft_error").Inc()
			}
			return nil, err
		}
	} else if patcher, ok := v.storage.(vectorNamespacePatcher); ok {
		// A replicated store merges the request's keys at apply time, so
		// a concurrent patch of other keys from another instance survives.
		if err := patcher.PatchNamespace(ctx, scoped, req.IndexConfig, metadata, now); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("update_namespace", "storage_error").Inc()
			}
			return nil, vectorStorageError("update namespace", req.Namespace, 0, err)
		}
	} else if err := v.storage.UpdateNamespace(ctx, scoped, update); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("update_namespace", "storage_error").Inc()
		}
		return nil, vectorStorageError("update namespace", req.Namespace, 0, err)
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace":        req.Namespace,
		"requires_rebuild": requiresRebuild,
	}).Info("namespace updated successfully")

	return &UpdateNamespaceResponse{
		Namespace:       req.Namespace,
		RequiresRebuild: requiresRebuild,
		Timestamp:       now,
		Success:         true,
	}, nil
}

// DeleteNamespace removes a vector namespace and all its vectors.
func (v *vectorService) DeleteNamespace(ctx context.Context, req *DeleteNamespaceRequest) (*DeleteNamespaceResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("delete_namespace").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateDeleteNamespaceRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("delete_namespace", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	v.logger.WithField("namespace", req.Namespace).Debug("deleting namespace")

	info, err := v.storage.GetNamespaceInfo(ctx, scoped)
	var vectorsDeleted uint64
	if err == nil {
		vectorsDeleted = info.VectorCount
	}

	if v.raftNode != nil {
		cmd := statemachine.NewDeleteNamespaceCommand(scoped, v.nodeID)
		if err := v.proposeToRaft(ctx, cmd); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("delete_namespace", "raft_error").Inc()
			}
			return nil, err
		}

		v.indexMu.Lock()
		delete(v.hnswIndexes, scoped)
		v.indexMu.Unlock()

		if v.metrics != nil {
			v.metrics.namespacesDeleted.Inc()
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Set(0)
		}

		v.logger.WithField("namespace", req.Namespace).Info("namespace deleted successfully via Raft")

		return &DeleteNamespaceResponse{
			Success:        true,
			VectorsDeleted: vectorsDeleted,
			Timestamp:      time.Now().UnixNano(),
		}, nil
	}

	if err := v.storage.DeleteNamespace(ctx, scoped); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("delete_namespace", "storage_error").Inc()
		}
		return nil, vectorStorageError("delete namespace", req.Namespace, 0, err)
	}

	v.indexMu.Lock()
	delete(v.hnswIndexes, scoped)
	v.indexMu.Unlock()

	if v.metrics != nil {
		v.metrics.namespacesDeleted.Inc()
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Set(0)
	}

	v.logger.WithField("namespace", req.Namespace).Info("namespace deleted successfully")

	return &DeleteNamespaceResponse{
		Success:        true,
		VectorsDeleted: vectorsDeleted,
		Timestamp:      time.Now().UnixNano(),
	}, nil
}

// ListNamespaces returns all available vector namespaces.
func (v *vectorService) ListNamespaces(ctx context.Context, req *ListNamespacesRequest) (*ListNamespacesResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("list_namespaces").Observe(time.Since(start).Seconds())
		}
	}()

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	namespaces, err := v.storage.ListNamespaces(ctx)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("list_namespaces", "storage_error").Inc()
		}
		return nil, vectorStorageError("list namespaces", "", 0, err)
	}

	// filterNamespacesByTenant returns only the caller's namespaces with
	// logical (unscoped) names in the Name field.
	tenantFiltered := v.filterNamespacesByTenant(ctx, namespaces)

	filtered := make([]*NamespaceInfo, 0)
	for _, ns := range tenantFiltered {
		// ns.Name is already the logical name after filterNamespacesByTenant.
		if req.Prefix != "" && len(ns.Name) >= len(req.Prefix) {
			if ns.Name[:len(req.Prefix)] != req.Prefix {
				continue
			}
		}
		filtered = append(filtered, &NamespaceInfo{
			Namespace:      ns.Name,
			Dimension:      ns.Dimension,
			VectorCount:    ns.VectorCount,
			DistanceMetric: ns.DistanceMetric,
			IndexType:      reportedIndexType(ns.IndexType),
			IndexConfig:    ns.IndexConfig,
			Metadata:       ns.Metadata,
			CreatedAt:      ns.CreatedAt,
			UpdatedAt:      ns.UpdatedAt,
		})
	}

	totalCount := len(filtered)
	offset := req.Offset
	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	endIdx := offset + limit
	if endIdx > len(filtered) {
		endIdx = len(filtered)
	}
	if offset > len(filtered) {
		filtered = []*NamespaceInfo{}
	} else {
		filtered = filtered[offset:endIdx]
	}

	return &ListNamespacesResponse{
		Namespaces: filtered,
		TotalCount: totalCount,
		Timestamp:  time.Now().UnixNano(),
	}, nil
}

// GetNamespaceInfo retrieves metadata about a specific namespace.
func (v *vectorService) GetNamespaceInfo(ctx context.Context, req *GetNamespaceInfoRequest) (*GetNamespaceInfoResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("get_namespace_info").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateGetNamespaceInfoRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_namespace_info", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	info, err := v.storage.GetNamespaceInfo(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_namespace_info", "not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}
	if err := checkStoredGeometry(scoped, info); err != nil {
		return nil, err
	}

	metadata := make(map[string]interface{})
	if info.Metadata != nil {
		for k, val := range info.Metadata {
			metadata[k] = val
		}
	}

	indexConfig := info.IndexConfig
	if indexConfig == nil {
		indexConfig = make(map[string]string)
	}

	distanceMetric := reportedDistanceMetric(info.DistanceMetric)

	indexType := reportedIndexType(info.IndexType)

	return &GetNamespaceInfoResponse{
		Namespace:      req.Namespace, // logical name, not scoped storage key
		Dimension:      info.Dimension,
		VectorCount:    info.VectorCount,
		DistanceMetric: distanceMetric,
		IndexType:      indexType,
		IndexConfig:    indexConfig,
		Metadata:       metadata,
		CreatedAt:      info.CreatedAt,
		UpdatedAt:      info.UpdatedAt,
	}, nil
}

// =============================================================================
// Vector CRUD Operations
// =============================================================================

// UpsertVector inserts or updates a vector with optional metadata.
func (v *vectorService) UpsertVector(ctx context.Context, req *UpsertVectorRequest) (*UpsertVectorResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("upsert_vector").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateUpsertVectorRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("upsert_vector", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	return v.upsertVectorLocked(ctx, scoped, req)
}

// upsertVectorLocked is UpsertVector's body: the caller holds v.mu read
// and v.writeMu and has validated req, so a read-modify-write such as
// UpdateMetadata runs its read and this write as one step.
func (v *vectorService) upsertVectorLocked(ctx context.Context, scoped string, req *UpsertVectorRequest) (*UpsertVectorResponse, error) {
	nsInfo, err := v.namespaceRecord(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("upsert_vector", "namespace_not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}
	if err := checkStoredGeometry(scoped, nsInfo); err != nil {
		return nil, err
	}

	// #nosec G115 -- vector dimension bounded by practical limits
	if nsInfo.Dimension > 0 && uint32(len(req.Vector)) != nsInfo.Dimension {
		if v.metrics != nil {
			v.metrics.operationErrors.With("upsert_vector", "invalid_dimension").Inc()
		}
		return nil, &DimensionMismatchError{Expected: int(nsInfo.Dimension), Actual: len(req.Vector)}
	}

	now := time.Now().UnixNano()

	if v.raftNode != nil {
		cmd := statemachine.NewUpsertCommand(scoped, req.ID, req.Vector, req.Metadata, v.nodeID)
		var applied sm.Result
		// The proposal and its index insert are one step under writeMu
		// (held by the caller), so a concurrent delete of the ID cannot
		// land between them.
		if err := v.proposeToRaftResult(ctx, cmd, &applied); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("upsert_vector", "raft_error").Inc()
			}
			return nil, err
		}

		index, err := v.ensureHNSWIndex(ctx, scoped)
		if err != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": req.Namespace,
				"error":     err,
			}).Warn("failed to ensure HNSW index after upsert")
		} else {
			if insertErr := index.Insert(req.ID, req.Vector); insertErr != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": req.Namespace,
					"id":        req.ID,
					"error":     insertErr,
				}).Warn("failed to insert vector into local HNSW index")
			}
		}

		if v.metrics != nil {
			v.metrics.vectorsUpserted.Inc()
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Inc()
		}

		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"id":        req.ID,
		}).Debug("vector upserted successfully via Raft")

		return &UpsertVectorResponse{
			ID:        req.ID,
			Version:   1,
			Timestamp: now,
			Success:   true,
			Created:   statemachine.UpsertCreated(applied.Data),
		}, nil
	}

	vecValue := &vector.VectorValue{
		ID:        req.ID,
		Embedding: req.Vector,
		Metadata:  convertToStringMap(req.Metadata),
		CreatedAt: now,
		UpdatedAt: now,
		Version:   1,
	}

	// The existence read, the write and the index insert are one step under
	// writeMu (held by the caller), so of two upserts of a missing ID exactly
	// one reports created and a concurrent delete of the ID cannot land
	// between write and index.
	var created bool
	if reporting, ok := v.storage.(createdReportingVectorStorage); ok {
		// Storage that proposes to a replicated group decides whether the
		// vector was new in the batch that writes it: writeMu serializes
		// only this service, not the group's other replicas.
		created, err = reporting.UpsertVectorCreated(ctx, scoped, vecValue)
	} else {
		created = v.vectorIsNew(ctx, scoped, req.ID)
		err = v.storage.UpsertVector(ctx, scoped, vecValue)
	}
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("upsert_vector", "storage_error").Inc()
		}
		return nil, vectorStorageError("upsert vector", req.Namespace, req.ID, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists {
		if err := index.Insert(req.ID, req.Vector); err != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": req.Namespace,
				"id":        req.ID,
				"error":     err,
			}).Warn("failed to insert vector into HNSW index")
		}
	}

	if v.metrics != nil {
		v.metrics.vectorsUpserted.Inc()
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Inc()
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"id":        req.ID,
	}).Debug("vector upserted successfully")

	return &UpsertVectorResponse{
		ID:        req.ID,
		Version:   1,
		Timestamp: now,
		Success:   true,
		Created:   created,
	}, nil
}

// vectorIsNew reports whether no vector with id is stored in the scoped
// namespace yet, so an upsert can say whether it created or replaced one.
// Only a not-found answer counts as new: a read error leaves it false.
func (v *vectorService) vectorIsNew(ctx context.Context, scoped string, id uint64) bool {
	_, err := v.storage.GetVector(ctx, scoped, id)
	return errors.Is(err, vector.ErrVectorNotFound)
}

// GetVector retrieves a vector by ID with optional metadata.
func (v *vectorService) GetVector(ctx context.Context, req *GetVectorRequest) (*GetVectorResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("get_vector").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateGetVectorRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_vector", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	vecValue, err := v.storage.GetVector(ctx, scoped, req.ID)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_vector", "not_found").Inc()
		}
		return nil, vectorStorageError("find vector", req.Namespace, req.ID, err)
	}

	resp := &GetVectorResponse{
		ID:        vecValue.ID,
		Version:   vecValue.Version,
		CreatedAt: vecValue.CreatedAt,
		UpdatedAt: vecValue.UpdatedAt,
		Found:     true,
	}

	if req.IncludeVector {
		resp.Vector = vecValue.Embedding
	}

	if req.IncludeMetadata {
		resp.Metadata = convertFromStringMap(vecValue.Metadata)
	}

	return resp, nil
}

// DeleteVector removes a vector from the namespace.
func (v *vectorService) DeleteVector(ctx context.Context, req *DeleteVectorRequest) (*DeleteVectorResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("delete_vector").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateDeleteVectorRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("delete_vector", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	if v.raftNode != nil {
		cmd := statemachine.NewDeleteCommand(scoped, req.ID, v.nodeID)
		// The proposal and its index delete are one step under writeMu.
		v.writeMu.Lock()
		if err := v.proposeToRaft(ctx, cmd); err != nil {
			v.writeMu.Unlock()
			if v.metrics != nil {
				v.metrics.operationErrors.With("delete_vector", "raft_error").Inc()
			}
			return nil, err
		}

		v.indexMu.RLock()
		index, exists := v.hnswIndexes[scoped]
		v.indexMu.RUnlock()
		if exists {
			if deleteErr := index.Delete(req.ID); deleteErr != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": req.Namespace,
					"id":        req.ID,
					"error":     deleteErr,
				}).Warn("failed to delete vector from local HNSW index")
			}
		}
		v.writeMu.Unlock()

		if v.metrics != nil {
			v.metrics.vectorsDeleted.Inc()
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Dec()
		}

		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"id":        req.ID,
		}).Debug("vector deleted successfully via Raft")

		return &DeleteVectorResponse{
			Success:   true,
			Timestamp: time.Now().UnixNano(),
		}, nil
	}

	// The storage delete and its index delete are one step under writeMu.
	v.writeMu.Lock()
	err := v.storage.DeleteVector(ctx, scoped, req.ID)
	if err != nil {
		v.writeMu.Unlock()
		if v.metrics != nil {
			v.metrics.operationErrors.With("delete_vector", "storage_error").Inc()
		}
		return nil, vectorStorageError("delete vector", req.Namespace, req.ID, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists {
		if err := index.Delete(req.ID); err != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": req.Namespace,
				"id":        req.ID,
				"error":     err,
			}).Warn("failed to delete vector from HNSW index")
		}
	}
	v.writeMu.Unlock()

	if v.metrics != nil {
		v.metrics.vectorsDeleted.Inc()
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Dec()
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"id":        req.ID,
	}).Debug("vector deleted successfully")

	return &DeleteVectorResponse{
		Success:   true,
		Timestamp: time.Now().UnixNano(),
	}, nil
}

// BatchUpsert inserts or updates multiple vectors atomically.
func (v *vectorService) BatchUpsert(ctx context.Context, req *BatchUpsertRequest) (*BatchUpsertResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("batch_upsert").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateBatchUpsertRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("batch_upsert", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	// The namespace's dimension is the bound every vector in the batch is
	// checked against, so a batch is never written without it: an
	// unreadable namespace would otherwise validate any internally
	// consistent batch of the wrong length.
	info, err := v.namespaceRecord(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("batch_upsert", "namespace_not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}
	if err := checkStoredGeometry(scoped, info); err != nil {
		return nil, err
	}
	dimension := info.Dimension

	// The whole batch is validated before any of it is written: a vector
	// of the wrong length, once stored, poisons every index over the
	// namespace (an IVF index cannot train past it).
	if err := validateBatchDimensions(req.Vectors, dimension); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("batch_upsert", "invalid_dimension").Inc()
		}
		return nil, err
	}

	now := time.Now().UnixNano()
	ids := make([]uint64, len(req.Vectors))
	versions := make([]uint64, len(req.Vectors))

	for i, vec := range req.Vectors {
		ids[i] = vec.ID
		versions[i] = 1
	}

	if v.raftNode != nil {
		batchIDs := make([]uint64, len(req.Vectors))
		batchVectors := make([][]float32, len(req.Vectors))
		for i, vec := range req.Vectors {
			batchIDs[i] = vec.ID
			batchVectors[i] = vec.Vector
		}

		cmd := statemachine.NewBatchUpsertCommand(scoped, batchIDs, batchVectors, v.nodeID)
		// The proposal and its index inserts are one step under writeMu.
		v.writeMu.Lock()
		if err := v.proposeToRaft(ctx, cmd); err != nil {
			v.writeMu.Unlock()
			if v.metrics != nil {
				v.metrics.operationErrors.With("batch_upsert", "raft_error").Inc()
			}
			return nil, err
		}

		index, err := v.ensureHNSWIndex(ctx, scoped)
		if err != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": req.Namespace,
				"error":     err,
			}).Warn("failed to ensure HNSW index after batch upsert")
		} else {
			for i := range req.Vectors {
				if insertErr := index.Insert(batchIDs[i], batchVectors[i]); insertErr != nil {
					v.logger.WithFields(map[string]interface{}{
						"namespace": req.Namespace,
						"id":        batchIDs[i],
						"error":     insertErr,
					}).Warn("failed to insert vector into local HNSW index")
				}
			}
		}
		v.writeMu.Unlock()

		if v.metrics != nil {
			v.metrics.vectorsUpserted.Add(float64(len(req.Vectors)))
			v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Add(float64(len(req.Vectors)))
		}

		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"count":     len(req.Vectors),
		}).Debug("batch upsert completed successfully via Raft")

		return &BatchUpsertResponse{
			IDs:           ids,
			Versions:      versions,
			Timestamp:     now,
			Success:       true,
			InsertedCount: len(req.Vectors),
		}, nil
	}

	vecs := make([]*vector.VectorValue, len(req.Vectors))
	for i, vec := range req.Vectors {
		vecs[i] = &vector.VectorValue{
			ID:        vec.ID,
			Embedding: vec.Vector,
			Metadata:  convertToStringMap(vec.Metadata),
			CreatedAt: now,
			UpdatedAt: now,
			Version:   1,
		}
	}

	// The storage write and its index inserts are one step under writeMu.
	v.writeMu.Lock()
	if err := v.storage.BatchUpsertVectors(ctx, scoped, vecs); err != nil {
		v.writeMu.Unlock()
		if v.metrics != nil {
			v.metrics.operationErrors.With("batch_upsert", "storage_error").Inc()
		}
		return nil, vectorStorageError("batch upsert vectors", req.Namespace, 0, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists {
		for _, vec := range req.Vectors {
			if err := index.Insert(vec.ID, vec.Vector); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": req.Namespace,
					"id":        vec.ID,
					"error":     err,
				}).Warn("failed to insert vector into HNSW index")
			}
		}
	}
	v.writeMu.Unlock()

	if v.metrics != nil {
		v.metrics.vectorsUpserted.Add(float64(len(req.Vectors)))
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Add(float64(len(req.Vectors)))
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"count":     len(req.Vectors),
	}).Debug("batch upsert completed successfully")

	return &BatchUpsertResponse{
		IDs:           ids,
		Versions:      versions,
		Timestamp:     now,
		Success:       true,
		InsertedCount: len(req.Vectors),
	}, nil
}

// =============================================================================
// Search Operations
// =============================================================================

// SearchSimilar performs k-nearest neighbor similarity search.
func (v *vectorService) SearchSimilar(ctx context.Context, req *SearchSimilarRequest) (*SearchSimilarResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("search_similar").Observe(time.Since(start).Seconds())
			v.metrics.searchesPerformed.Inc()
		}
	}()

	if err := v.validateSearchSimilarRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("search_similar", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	search, err := v.namespaceSearch(ctx, scoped)
	if err != nil {
		if unsupported, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("search_similar", "unsupported_geometry").Inc()
			}
			return nil, unsupported
		}
		if sealed, ok := errors.AsType[*BarrierSealedError](translateVectorSealed(err)); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("search_similar", "barrier_sealed").Inc()
			}
			return nil, sealed
		}
		// Only a namespace that does not exist answers with no results;
		// a refused or failed read is the caller's error, never an empty
		// successful search.
		if !errors.Is(err, vector.ErrNamespaceNotFound) {
			if v.metrics != nil {
				v.metrics.operationErrors.With("search_similar", "read_failed").Inc()
			}
			return nil, err
		}
		v.logger.WithFields(map[string]interface{}{
			"namespace": req.Namespace,
			"error":     err,
		}).Debug("namespace not available on this node yet, returning empty results")
		return &SearchSimilarResponse{
			Results:       []*VectorSearchResult{},
			QueryDuration: 0,
			Timestamp:     time.Now().UnixNano(),
		}, nil
	}

	searchStart := time.Now()
	results, err := search(req.QueryVector, req.K)
	if err != nil {
		if errors.Is(err, hnsw.ErrEmptyIndex) {
			return &SearchSimilarResponse{
				Results:       []*VectorSearchResult{},
				QueryDuration: time.Since(searchStart).Nanoseconds(),
				Timestamp:     time.Now().UnixNano(),
			}, nil
		}
		if untrained, ok := errors.AsType[*VectorIndexUntrainedError](err); ok {
			return nil, untrained
		}
		if v.metrics != nil {
			v.metrics.operationErrors.With("search_similar", "search_failed").Inc()
		}
		return nil, &VectorOperationError{Op: "HNSW search", Err: err}
	}
	queryDuration := time.Since(searchStart).Nanoseconds()

	searchResults := make([]*VectorSearchResult, 0, len(results))
	for i, res := range results {
		if req.MinScore > 0 && res.Distance > req.MinScore {
			continue
		}

		result := &VectorSearchResult{
			ID:       res.ID,
			Score:    res.Distance,
			Distance: res.Distance,
			Rank:     i + 1,
		}

		if req.IncludeVectors || req.IncludeMetadata {
			vec, err := v.storage.GetVector(ctx, scoped, res.ID)
			if err == nil {
				if req.IncludeVectors {
					result.Vector = vec.Embedding
				}
				if req.IncludeMetadata {
					result.Metadata = convertFromStringMap(vec.Metadata)

					if req.MetadataFilter != nil && !matchesMetadataFilter(result.Metadata, req.MetadataFilter) {
						continue
					}
				}
			}
		}

		searchResults = append(searchResults, result)
	}

	return &SearchSimilarResponse{
		Results:       searchResults,
		Timestamp:     time.Now().UnixNano(),
		QueryDuration: queryDuration,
	}, nil
}

// SearchByMetadata performs metadata-based vector search.
func (v *vectorService) SearchByMetadata(ctx context.Context, req *SearchByMetadataRequest) (*SearchByMetadataResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("search_by_metadata").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateSearchByMetadataRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("search_by_metadata", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	filters := make([]vector.MetadataFilter, 0, len(req.Filters))
	for key, value := range req.Filters {
		filters = append(filters, vector.MetadataFilter{
			Field:    key,
			Value:    fmt.Sprintf("%v", value),
			Operator: vector.FilterEqual,
		})
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	vecs, err := v.storage.ScanByMultipleFilters(ctx, scoped, filters, &vector.ScanOptions{Limit: limit, Offset: req.Offset})
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("search_by_metadata", "scan_failed").Inc()
		}
		return nil, vectorStorageError("metadata scan", req.Namespace, 0, err)
	}

	results := make([]*VectorData, len(vecs))
	for i, vec := range vecs {
		results[i] = &VectorData{
			ID:        vec.ID,
			Version:   vec.Version,
			CreatedAt: vec.CreatedAt,
			UpdatedAt: vec.UpdatedAt,
		}

		if req.IncludeVectors {
			results[i].Vector = vec.Embedding
		}

		if req.IncludeMetadata {
			results[i].Metadata = convertFromStringMap(vec.Metadata)
		}
	}

	return &SearchByMetadataResponse{
		Results:    results,
		TotalCount: uint64(len(results)),
		Timestamp:  time.Now().UnixNano(),
		NextCursor: "",
	}, nil
}

// HybridSearch combines similarity and metadata filtering.
func (v *vectorService) HybridSearch(ctx context.Context, req *HybridSearchRequest) (*HybridSearchResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("hybrid_search").Observe(time.Since(start).Seconds())
		}
	}()

	similarReq := &SearchSimilarRequest{
		Namespace:       req.Namespace,
		QueryVector:     req.QueryVector,
		K:               req.K * 2,
		EfSearch:        req.EfSearch,
		MinScore:        req.MinScore,
		IncludeVectors:  req.IncludeVectors,
		IncludeMetadata: true,
		Consistency:     req.Consistency,
	}

	similarResp, err := v.SearchSimilar(ctx, similarReq)
	if err != nil {
		return nil, err
	}

	filtered := make([]*VectorSearchResult, 0)
	for _, result := range similarResp.Results {
		if matchesMetadataFilter(result.Metadata, req.MetadataFilter) {
			filtered = append(filtered, result)
			if len(filtered) >= req.K {
				break
			}
		}
	}

	return &HybridSearchResponse{
		Results:         filtered,
		TotalCandidates: len(similarResp.Results),
		TotalFiltered:   len(filtered),
		Timestamp:       time.Now().UnixNano(),
		QueryDuration:   similarResp.QueryDuration,
	}, nil
}

// =============================================================================
// Index Management
// =============================================================================

// RebuildIndex rebuilds the vector index for a namespace.
func (v *vectorService) RebuildIndex(ctx context.Context, req *RebuildIndexRequest) (*RebuildIndexResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("rebuild_index").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateRebuildIndexRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("rebuild_index", "invalid_input").Inc()
		}
		return nil, err
	}

	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		return nil, &VectorServiceClosedError{}
	}
	v.mu.RUnlock()

	jobID := uuid.New().String()
	scoped := scopedFromContext(ctx, req.Namespace)

	info, err := v.storage.GetNamespaceInfo(ctx, scoped)
	if err != nil {
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}

	job := &RebuildJobState{
		JobID:            jobID,
		Namespace:        req.Namespace,
		InProgress:       true,
		VectorsProcessed: 0,
		TotalVectors:     info.VectorCount,
		StartedAt:        time.Now(),
	}

	v.jobMu.Lock()
	v.rebuildJobs[jobID] = job
	v.jobMu.Unlock()

	if req.Async {
		// The rebuild outlives the request, so it runs on the service's
		// background context rather than ctx, which ends when the request
		// returns: Close cancels it and waits.
		err := v.startBackground(func(bgCtx context.Context) {
			if err := v.performIndexRebuild(bgCtx, jobID, scoped, info, req.IndexConfig); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"job_id":    jobID,
					"namespace": req.Namespace,
					"error":     err,
				}).Error("background index rebuild failed")
			}
		})
		if err != nil {
			v.jobMu.Lock()
			delete(v.rebuildJobs, jobID)
			v.jobMu.Unlock()
			return nil, err
		}

		return &RebuildIndexResponse{
			JobID:                  jobID,
			Status:                 "in_progress",
			VectorsProcessed:       0,
			TotalVectors:           info.VectorCount,
			PercentComplete:        0.0,
			EstimatedTimeRemaining: 0,
			Timestamp:              time.Now().UnixNano(),
			Success:                false,
		}, nil
	}

	if err := v.performIndexRebuild(ctx, jobID, scoped, info, req.IndexConfig); err != nil {
		return nil, err
	}

	job.mu.RLock()
	completed := job.CompletedAt
	job.mu.RUnlock()

	var ts int64
	if completed != nil {
		ts = completed.UnixNano()
	}

	return &RebuildIndexResponse{
		JobID:                  jobID,
		Status:                 "completed",
		VectorsProcessed:       info.VectorCount,
		TotalVectors:           info.VectorCount,
		PercentComplete:        100.0,
		EstimatedTimeRemaining: 0,
		Timestamp:              ts,
		Success:                true,
	}, nil
}

// GetRebuildProgress retrieves the progress of an index rebuild operation.
func (v *vectorService) GetRebuildProgress(ctx context.Context, req *GetRebuildProgressRequest) (*GetRebuildProgressResponse, error) {
	if err := v.validateGetRebuildProgressRequest(req); err != nil {
		return nil, err
	}

	var job *RebuildJobState
	var found bool

	v.jobMu.RLock()
	if req.JobID != "" {
		job, found = v.rebuildJobs[req.JobID]
	} else {
		var latestStartTime time.Time
		for _, j := range v.rebuildJobs {
			j.mu.RLock()
			if j.Namespace == req.Namespace && j.StartedAt.After(latestStartTime) {
				job = j
				latestStartTime = j.StartedAt
				found = true
			}
			j.mu.RUnlock()
		}
	}
	v.jobMu.RUnlock()

	if !found {
		id := req.JobID
		if id == "" {
			id = req.Namespace
		}
		return nil, &VectorJobNotFoundError{Job: "rebuild", ID: id}
	}

	job.mu.RLock()
	defer job.mu.RUnlock()

	var percentComplete float64
	if job.CompletedAt != nil && job.Error == nil {
		percentComplete = 100.0
	} else if job.TotalVectors > 0 {
		percentComplete = float64(job.VectorsProcessed) / float64(job.TotalVectors) * 100.0
	}

	elapsed := time.Since(job.StartedAt)
	elapsedMs := elapsed.Milliseconds()

	var estimatedRemainingMs int64
	if job.InProgress && job.VectorsProcessed > 0 && job.TotalVectors > job.VectorsProcessed {
		rate := float64(job.VectorsProcessed) / float64(elapsedMs)
		if rate > 0 {
			remaining := job.TotalVectors - job.VectorsProcessed
			estimatedRemainingMs = int64(float64(remaining) / rate)
		}
	}

	var status string
	switch {
	case job.Error != nil:
		status = "failed"
	case job.CompletedAt != nil:
		status = "completed"
	case job.InProgress:
		status = "running"
	default:
		status = "pending"
	}

	var errMsg string
	if job.Error != nil {
		errMsg = job.Error.Error()
	}

	var completedAt int64
	if job.CompletedAt != nil {
		completedAt = job.CompletedAt.Unix()
	}

	return &GetRebuildProgressResponse{
		JobID:                    job.JobID,
		Namespace:                job.Namespace,
		Status:                   status,
		VectorsProcessed:         job.VectorsProcessed,
		TotalVectors:             job.TotalVectors,
		PercentComplete:          percentComplete,
		ElapsedTimeMs:            elapsedMs,
		EstimatedTimeRemainingMs: estimatedRemainingMs,
		StartedAt:                job.StartedAt.Unix(),
		CompletedAt:              completedAt,
		Error:                    errMsg,
	}, nil
}

// performIndexRebuild performs the actual index rebuild operation.
func (v *vectorService) performIndexRebuild(ctx context.Context, jobID, namespace string, info *vector.NamespaceInfo, indexConfig map[string]string) error {
	v.jobMu.RLock()
	job, exists := v.rebuildJobs[jobID]
	v.jobMu.RUnlock()

	if !exists {
		return &VectorJobNotFoundError{Job: "rebuild", ID: jobID}
	}

	defer func() {
		job.mu.Lock()
		job.InProgress = false
		now := time.Now()
		job.CompletedAt = &now
		job.mu.Unlock()
	}()

	if v.applyHost != nil {
		if err := v.rebuildHostIndex(ctx, namespace, info, indexConfig); err != nil {
			job.mu.Lock()
			job.Error = err
			job.mu.Unlock()
			return err
		}
		job.mu.Lock()
		job.VectorsProcessed = info.VectorCount
		job.mu.Unlock()
		v.logger.WithFields(map[string]interface{}{
			"namespace": namespace,
			"job_id":    jobID,
		}).Info("index rebuild completed successfully")
		return nil
	}

	newIndex, err := v.newNamespaceIndex(info, indexConfig)
	if err != nil {
		job.mu.Lock()
		job.Error = err
		job.mu.Unlock()
		return &VectorOperationError{Op: "create new index", Err: err}
	}

	opts := &vector.ScanOptions{
		Limit: 1000,
	}

	// Page by ID: each page starts one past the previous page's last ID, so a
	// vector written during the rebuild cannot shift the rest of the walk.
	for {
		// Close cancels an async rebuild's context; stop between pages
		// rather than scan storage its owner is about to close.
		if err := ctx.Err(); err != nil {
			job.mu.Lock()
			job.Error = err
			job.mu.Unlock()
			return &VectorOperationError{Op: "scan vectors", Err: err}
		}
		vecs, err := v.storage.ScanNamespace(ctx, namespace, opts)
		if err != nil {
			job.mu.Lock()
			job.Error = err
			job.mu.Unlock()
			return &VectorOperationError{Op: "scan vectors", Err: err}
		}

		if len(vecs) == 0 {
			break
		}

		for _, vec := range vecs {
			if err := newIndex.Insert(vec.ID, vec.Embedding); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": namespace,
					"id":        vec.ID,
					"error":     err,
				}).Warn("failed to insert vector into new index")
			}

			job.mu.Lock()
			job.VectorsProcessed++
			job.mu.Unlock()
		}

		lastID := vecs[len(vecs)-1].ID
		if len(vecs) < opts.Limit || lastID == math.MaxUint64 {
			break
		}
		opts.FromID = lastID + 1
	}

	v.indexMu.Lock()
	v.hnswIndexes[namespace] = newIndex
	v.indexMu.Unlock()

	v.logger.WithFields(map[string]interface{}{
		"namespace": namespace,
		"job_id":    jobID,
	}).Info("index rebuild completed successfully")

	return nil
}

// rebuildHostIndex rebuilds the index an apply host's searches read: the
// engine's ANN index on v.applyShardID, not the service-local index, which
// that mode never searches. Index parameters that differ from the stored
// record are proposed as a reconfigure, after which every replica rebuilds
// its own index under them; otherwise the rebuild is node-local on the
// answering node.
func (v *vectorService) rebuildHostIndex(ctx context.Context, namespace string, info *vector.NamespaceInfo, indexConfig map[string]string) error {
	now := time.Now().UnixNano()
	if update, changed := vector.MergeNamespaceUpdate(info, indexConfig, nil, now); changed {
		// Only the keys this rebuild sets are proposed, merged at apply
		// time: a whole-record snapshot would overwrite a key another
		// replica committed after info was read.
		if patcher, ok := v.storage.(vectorNamespacePatcher); ok {
			if err := patcher.PatchNamespace(ctx, namespace, indexConfig, nil, now); err != nil {
				return vectorStorageError("reconfigure index", namespace, 0, err)
			}
			return nil
		}
		if err := v.storage.UpdateNamespace(ctx, namespace, update); err != nil {
			return vectorStorageError("reconfigure index", namespace, 0, err)
		}
		return nil
	}
	if _, err := v.applyHost.SyncRead(ctx, v.applyShardID, VectorRebuildQuery{Namespace: hostNamespace(namespace)}); err != nil {
		return &VectorOperationError{Op: "rebuild index", Err: translateVectorSealed(err)}
	}
	return nil
}

// GetIndexStats retrieves statistics about the vector index.
func (v *vectorService) GetIndexStats(ctx context.Context, req *GetIndexStatsRequest) (*GetIndexStatsResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("get_index_stats").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateGetIndexStatsRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_index_stats", "invalid_input").Inc()
		}
		return nil, err
	}

	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	info, err := v.namespaceRecord(ctx, scoped)
	if err != nil {
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}

	var indexCount int64
	var indexSizeBytes uint64
	var memoryUsageBytes uint64

	var index interfaces.HNSWIndex
	exists := false
	if v.applyHost != nil {
		// Searches on an apply host run on the engine's index, which every
		// replica updates as it applies: report that index, never this
		// service's local cache, which no other replica's write reaches.
		n, err := v.engineIndexCount(ctx, scoped)
		if err != nil {
			return nil, err
		}
		indexCount = n
		if n > 0 {
			const baseNodeOverhead = 8 + 8 + 24 + 48                       // 88 bytes
			perNode := uint64(baseNodeOverhead) + uint64(info.Dimension)*4 //nolint:gosec // G115: Dimension is validated positive
			indexSizeBytes = uint64(n) * perNode                           // #nosec G115 -- n > 0
			memoryUsageBytes = indexSizeBytes + (indexSizeBytes / 5)
		}
	} else {
		v.indexMu.RLock()
		index, exists = v.hnswIndexes[scoped]
		v.indexMu.RUnlock()
	}

	if exists {
		indexCount = index.Count()

		stats := index.GetStats()
		if stats != nil && stats.NodeCount > 0 {
			const baseNodeOverhead = 8 + 8 + 24 + 48 // 88 bytes

			vectorDataSize := uint64(stats.Dimensions) * 4 //nolint:gosec // G115: Dimensions is validated positive

			avgConnectionsPerNode := stats.AvgConnections
			maxLayers := stats.MaxLayer + 1
			if maxLayers < 1 {
				maxLayers = 1
			}
			connectionDataSize := uint64(avgConnectionsPerNode * float64(maxLayers) * 8)

			perNodeSize := uint64(baseNodeOverhead) + vectorDataSize + connectionDataSize

			indexSizeBytes = uint64(stats.NodeCount) * perNodeSize // #nosec G115 -- NodeCount is int64 from HNSW stats, always non-negative

			memoryUsageBytes = indexSizeBytes + (indexSizeBytes / 5)
		}
	}

	var vectorCount uint64
	if indexCount < 0 {
		v.logger.WithFields(map[string]interface{}{
			"namespace":   req.Namespace,
			"index_count": indexCount,
		}).Warn("negative index count detected, setting to 0")
		vectorCount = 0
	} else {
		vectorCount = uint64(indexCount)
	}

	return &GetIndexStatsResponse{
		Namespace:        req.Namespace,
		IndexType:        reportedIndexType(info.IndexType),
		DistanceMetric:   reportedDistanceMetric(info.DistanceMetric),
		VectorCount:      vectorCount,
		Dimension:        info.Dimension,
		IndexSizeBytes:   indexSizeBytes,
		MemoryUsageBytes: memoryUsageBytes,
		IndexConfig:      make(map[string]string),
		SearchPerformance: &IndexPerformanceMetrics{
			AverageSearchTimeMs: 0.0,
			P50SearchTimeMs:     0.0,
			P95SearchTimeMs:     0.0,
			P99SearchTimeMs:     0.0,
			TotalSearches:       0,
			CacheHitRate:        0.0,
		},
		Timestamp: time.Now().UnixNano(),
	}, nil
}

// =============================================================================
// Validation Methods
// =============================================================================

// maxNamespaceNameLen is the maximum byte length for a namespace name.
// DNS label rules cap component length at 63; we allow slightly more (255)
// to accommodate hierarchical logical names while still bounding storage key
// sizes without truncation.
const maxNamespaceNameLen = 255

// validateNamespaceName rejects namespace names that are empty, exceed the
// maximum length, or contain any byte below 0x20 (control characters) or the
// unit-separator byte (0x1f) used as the scoped-key separator. The check
// applies a conservative allowlist approach: only printable, non-control bytes
// are accepted. Callers use this helper before constructing scoped storage keys.
func validateNamespaceName(name string) error {
	if name == "" {
		return &InvalidNamespaceNameError{Name: name, Reason: "name must not be empty"}
	}
	if len(name) > maxNamespaceNameLen {
		return &InvalidNamespaceNameError{
			Name:   name,
			Reason: fmt.Sprintf("name exceeds maximum length of %d bytes", maxNamespaceNameLen),
		}
	}
	// Reject control characters (< 0x20) and the explicit separator byte (0x1f).
	// 0x1f (unit separator) is used as namespaceSep and must never appear in a
	// user-supplied name to prevent key-prefix collisions across tenants.
	for _, b := range []byte(name) {
		if b < 0x20 {
			return &InvalidNamespaceNameError{
				Name:   name,
				Reason: fmt.Sprintf("name contains illegal control character 0x%02x", b),
			}
		}
	}
	// Additionally reject a name that is only whitespace.
	if strings.TrimSpace(name) == "" {
		return &InvalidNamespaceNameError{Name: name, Reason: "name must not be blank"}
	}
	return nil
}

func (v *vectorService) validateCreateNamespaceRequest(req *CreateNamespaceRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if err := validateNamespaceName(req.Namespace); err != nil {
		return err
	}
	if req.Dimension == 0 {
		return &InvalidVectorError{Reason: "dimension must be greater than 0"}
	}
	metric, indexType, err := parseNamespaceGeometry(req.DistanceMetric, req.IndexType)
	if err != nil {
		return err
	}
	return v.checkGeometryFeature(metric, indexType)
}

func (v *vectorService) validateUpdateNamespaceRequest(req *UpdateNamespaceRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return validateNamespaceName(req.Namespace)
}

func (v *vectorService) validateDeleteNamespaceRequest(req *DeleteNamespaceRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return nil
}

func (v *vectorService) validateGetNamespaceInfoRequest(req *GetNamespaceInfoRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return nil
}

func (v *vectorService) validateUpsertVectorRequest(req *UpsertVectorRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.ID == 0 {
		return &InvalidVectorError{Reason: "ID must be greater than 0"}
	}
	if len(req.Vector) == 0 {
		return &InvalidVectorError{Reason: "vector is required"}
	}
	return nil
}

func (v *vectorService) validateGetVectorRequest(req *GetVectorRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.ID == 0 {
		return &InvalidVectorError{Reason: "ID must be greater than 0"}
	}
	return nil
}

func (v *vectorService) validateDeleteVectorRequest(req *DeleteVectorRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.ID == 0 {
		return &InvalidVectorError{Reason: "ID must be greater than 0"}
	}
	return nil
}

func (v *vectorService) validateBatchUpsertRequest(req *BatchUpsertRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if len(req.Vectors) == 0 {
		return &InvalidVectorError{Reason: "vectors is required"}
	}
	return nil
}

// validateBatchDimensions checks that every vector of a batch is present
// and has the namespace's dimension. When the namespace records none
// (dimension 0), the batch must still agree with itself: every vector
// takes the length of the first.
func validateBatchDimensions(vectors []*VectorData, dimension uint32) error {
	for i, vec := range vectors {
		if vec == nil {
			return &InvalidVectorError{Reason: "vectors must not contain nil entries"}
		}
		if i == 0 && dimension == 0 {
			dimension = uint32(len(vec.Vector))
		}
		if uint32(len(vec.Vector)) != dimension {
			return &DimensionMismatchError{Expected: int(dimension), Actual: len(vec.Vector)}
		}
	}
	return nil
}

func (v *vectorService) validateSearchSimilarRequest(req *SearchSimilarRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if len(req.QueryVector) == 0 {
		return &InvalidVectorError{Reason: "query vector is required"}
	}
	if req.K <= 0 {
		return &InvalidVectorError{Reason: "k must be greater than 0"}
	}
	return nil
}

func (v *vectorService) validateSearchByMetadataRequest(req *SearchByMetadataRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.Offset < 0 {
		return &InvalidVectorError{Reason: "offset cannot be negative"}
	}
	return nil
}

func (v *vectorService) validateRebuildIndexRequest(req *RebuildIndexRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return nil
}

func (v *vectorService) validateGetRebuildProgressRequest(req *GetRebuildProgressRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.JobID == "" && req.Namespace == "" {
		return &InvalidVectorError{Reason: "job_id or namespace is required"}
	}
	return nil
}

func (v *vectorService) validateGetIndexStatsRequest(req *GetIndexStatsRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return nil
}

// =============================================================================
// Helper Functions
// =============================================================================

// convertToStringMap converts map[string]interface{} to map[string]string.
func convertToStringMap(m map[string]interface{}) map[string]string {
	if m == nil {
		return nil
	}
	result := make(map[string]string, len(m))
	for k, val := range m {
		result[k] = fmt.Sprintf("%v", val)
	}
	return result
}

// convertFromStringMap converts map[string]string to map[string]interface{}.
func convertFromStringMap(m map[string]string) map[string]interface{} {
	if m == nil {
		return nil
	}
	result := make(map[string]interface{}, len(m))
	for k, val := range m {
		result[k] = val
	}
	return result
}

// matchesMetadataFilter checks if metadata matches filter criteria.
func matchesMetadataFilter(metadata, filter map[string]interface{}) bool {
	if len(filter) == 0 {
		return true
	}
	for key, value := range filter {
		metaValue, exists := metadata[key]
		if !exists {
			return false
		}
		if fmt.Sprintf("%v", metaValue) != fmt.Sprintf("%v", value) {
			return false
		}
	}
	return true
}

// =============================================================================
// Compaction Operations
// =============================================================================

// CompactNamespace triggers compaction for a vector namespace.
func (v *vectorService) CompactNamespace(ctx context.Context, req *CompactNamespaceRequest) (*CompactNamespaceResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("compact_namespace").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateCompactNamespaceRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("compact_namespace", "invalid_input").Inc()
		}
		return nil, err
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		return nil, &VectorServiceClosedError{}
	}
	v.mu.RUnlock()

	info, err := v.namespaceRecord(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("compact_namespace", "not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}
	if v.applyHost != nil {
		// The namespace lives in the database's replicated store, which
		// compacts itself: refuse, never record a job done that compacted
		// nothing.
		return nil, &VectorCompactionUnsupportedError{Namespace: req.Namespace}
	}

	operationID := uuid.New().String()

	job := &CompactionJobState{
		OperationID: operationID,
		Namespace:   req.Namespace,
		InProgress:  true,
		TotalBytes:  int64(info.StorageBytes),
		StartedAt:   time.Now(),
	}

	v.jobMu.Lock()
	v.compactionJobs[operationID] = job
	v.jobMu.Unlock()

	v.logger.WithFields(map[string]interface{}{
		"namespace":    req.Namespace,
		"operation_id": operationID,
		"async":        req.Async,
	}).Info("starting namespace compaction")

	if req.Async {
		// The compaction outlives the request, so it runs on the service's
		// background context rather than ctx: Close cancels it and waits.
		err := v.startBackground(func(bgCtx context.Context) {
			if err := v.performCompaction(bgCtx, operationID, scoped); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"operation_id": operationID,
					"namespace":    req.Namespace,
					"error":        err,
				}).Error("background compaction failed")
			}
		})
		if err != nil {
			v.jobMu.Lock()
			delete(v.compactionJobs, operationID)
			v.jobMu.Unlock()
			return nil, err
		}

		return &CompactNamespaceResponse{
			OperationID: operationID,
			StartedAt:   job.StartedAt.UnixNano(),
			Success:     false,
		}, nil
	}

	if err := v.performCompaction(ctx, operationID, scoped); err != nil {
		return nil, err
	}

	job.mu.RLock()
	bytesCompacted := job.BytesCompacted
	completedAt := job.CompletedAt
	job.mu.RUnlock()

	var completedAtNano *int64
	if completedAt != nil {
		ts := completedAt.UnixNano()
		completedAtNano = &ts
	}

	return &CompactNamespaceResponse{
		OperationID:    operationID,
		StartedAt:      job.StartedAt.UnixNano(),
		CompletedAt:    completedAtNano,
		BytesCompacted: bytesCompacted,
		Success:        true,
	}, nil
}

// performCompaction executes the actual compaction operation.
func (v *vectorService) performCompaction(ctx context.Context, operationID, namespace string) error {
	v.jobMu.RLock()
	job, exists := v.compactionJobs[operationID]
	v.jobMu.RUnlock()

	if !exists {
		return &VectorJobNotFoundError{Job: "compaction", ID: operationID}
	}

	defer func() {
		job.mu.Lock()
		job.InProgress = false
		now := time.Now()
		job.CompletedAt = &now
		job.mu.Unlock()
	}()

	// Close cancels an async compaction's context; one it cancelled before
	// the compaction began does not begin.
	if err := ctx.Err(); err != nil {
		job.mu.Lock()
		job.Error = err
		job.mu.Unlock()
		return &VectorOperationError{Op: "compaction", Err: err}
	}

	preStats, _ := v.storage.GetStats(ctx, namespace)
	var preSizeBytes int64
	if preStats != nil {
		preSizeBytes = int64(preStats.SizeBytes) //nolint:gosec // G115: SizeBytes is bounded by storage capacity
	}

	if err := v.storage.Compact(ctx, namespace); err != nil {
		job.mu.Lock()
		job.Error = err
		job.mu.Unlock()
		return &VectorOperationError{Op: "compaction", Err: err}
	}

	postStats, _ := v.storage.GetStats(ctx, namespace)
	var postSizeBytes int64
	if postStats != nil {
		postSizeBytes = int64(postStats.SizeBytes) //nolint:gosec // G115: SizeBytes is bounded by storage capacity
	}

	bytesCompacted := preSizeBytes - postSizeBytes
	if bytesCompacted < 0 {
		bytesCompacted = 0
	}

	job.mu.Lock()
	job.BytesCompacted = bytesCompacted
	job.mu.Unlock()

	v.logger.WithFields(map[string]interface{}{
		"namespace":       namespace,
		"operation_id":    operationID,
		"bytes_compacted": bytesCompacted,
	}).Info("compaction completed successfully")

	return nil
}

// GetCompactionProgress retrieves the progress of a compaction operation.
func (v *vectorService) GetCompactionProgress(ctx context.Context, req *GetCompactionProgressRequest) (*GetCompactionProgressResponse, error) {
	start := time.Now()
	defer func() {
		if v.metrics != nil {
			v.metrics.operationDuration.With("get_compaction_progress").Observe(time.Since(start).Seconds())
		}
	}()

	if err := v.validateGetCompactionProgressRequest(req); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("get_compaction_progress", "invalid_input").Inc()
		}
		return nil, err
	}

	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		return nil, &VectorServiceClosedError{}
	}
	v.mu.RUnlock()

	v.jobMu.RLock()
	defer v.jobMu.RUnlock()

	if req.OperationID != "" {
		job, exists := v.compactionJobs[req.OperationID]
		if !exists {
			return nil, &VectorJobNotFoundError{Job: "compaction", ID: req.OperationID}
		}

		job.mu.RLock()
		defer job.mu.RUnlock()

		var completedAt *int64
		if job.CompletedAt != nil {
			ts := job.CompletedAt.UnixNano()
			completedAt = &ts
		}

		var errMsg string
		if job.Error != nil {
			errMsg = job.Error.Error()
		}

		percentComplete := 0.0
		if job.TotalBytes > 0 {
			percentComplete = float64(job.BytesCompacted) / float64(job.TotalBytes) * 100
		}
		if !job.InProgress && job.Error == nil {
			percentComplete = 100.0
		}

		return &GetCompactionProgressResponse{
			OperationID:     job.OperationID,
			Namespace:       job.Namespace,
			BytesCompacted:  job.BytesCompacted,
			TotalBytes:      job.TotalBytes,
			PercentComplete: percentComplete,
			InProgress:      job.InProgress,
			StartedAt:       job.StartedAt.UnixNano(),
			CompletedAt:     completedAt,
			Error:           errMsg,
		}, nil
	}

	var latestJob *CompactionJobState
	for _, job := range v.compactionJobs {
		if job.Namespace == req.Namespace {
			if latestJob == nil || job.StartedAt.After(latestJob.StartedAt) {
				latestJob = job
			}
		}
	}

	if latestJob == nil {
		return nil, &VectorJobNotFoundError{Job: "compaction", ID: req.Namespace}
	}

	latestJob.mu.RLock()
	defer latestJob.mu.RUnlock()

	var completedAt *int64
	if latestJob.CompletedAt != nil {
		ts := latestJob.CompletedAt.UnixNano()
		completedAt = &ts
	}

	var errMsg string
	if latestJob.Error != nil {
		errMsg = latestJob.Error.Error()
	}

	percentComplete := 0.0
	if latestJob.TotalBytes > 0 {
		percentComplete = float64(latestJob.BytesCompacted) / float64(latestJob.TotalBytes) * 100
	}
	if !latestJob.InProgress && latestJob.Error == nil {
		percentComplete = 100.0
	}

	return &GetCompactionProgressResponse{
		OperationID:     latestJob.OperationID,
		Namespace:       latestJob.Namespace,
		BytesCompacted:  latestJob.BytesCompacted,
		TotalBytes:      latestJob.TotalBytes,
		PercentComplete: percentComplete,
		InProgress:      latestJob.InProgress,
		StartedAt:       latestJob.StartedAt.UnixNano(),
		CompletedAt:     completedAt,
		Error:           errMsg,
	}, nil
}

// validateCompactNamespaceRequest validates the compact namespace request.
func (v *vectorService) validateCompactNamespaceRequest(req *CompactNamespaceRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return &InvalidVectorError{Reason: "namespace is required"}
	}
	return nil
}

// validateGetCompactionProgressRequest validates the get compaction progress request.
func (v *vectorService) validateGetCompactionProgressRequest(req *GetCompactionProgressRequest) error {
	if req == nil {
		return &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.OperationID == "" && req.Namespace == "" {
		return &InvalidVectorError{Reason: "either operation_id or namespace is required"}
	}
	return nil
}

// =============================================================================
// Extended Vector Operations
// =============================================================================

// BatchDeleteVectors removes multiple vectors from the namespace: from
// storage in one batch, then from the live HNSW index, so SearchSimilar no
// longer returns them. If the batch storage call fails it falls back to
// DeleteVector per ID and reports the IDs that could not be deleted.
func (v *vectorService) BatchDeleteVectors(ctx context.Context, req *BatchDeleteVectorsRequest) (*BatchDeleteVectorsResponse, error) {
	start := time.Now()

	if req == nil {
		return nil, &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return nil, &InvalidVectorError{Reason: "namespace is required"}
	}
	if len(req.IDs) == 0 {
		return nil, &InvalidVectorError{Reason: "vector IDs must not be empty"}
	}
	for _, id := range req.IDs {
		if id == 0 {
			return nil, &InvalidVectorError{Reason: "ID must be greater than 0"}
		}
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	// A Raft-configured service deletes through consensus, as DeleteVector
	// does: one batch delete command carries every ID, so each replica
	// applies the same delete and none is left serving the vectors. A
	// failed proposal deletes nothing and is the caller's answer; it never
	// falls back to a node-local write.
	if v.raftNode != nil {
		err := v.admit(func() error {
			// The proposal and its index removal are one step under writeMu.
			v.writeMu.Lock()
			defer v.writeMu.Unlock()
			cmd := statemachine.NewBatchDeleteCommand(scoped, req.IDs, v.nodeID)
			if err := v.proposeToRaft(ctx, cmd); err != nil {
				if v.metrics != nil {
					v.metrics.operationErrors.With("batch_delete", "raft_error").Inc()
				}
				return err
			}
			v.removeFromLiveIndex(scoped, req.Namespace, req.IDs)
			return nil
		})
		if err != nil {
			return nil, err
		}
		if v.metrics != nil {
			v.metrics.operationDuration.With("batch_delete").Observe(time.Since(start).Seconds())
		}
		return &BatchDeleteVectorsResponse{
			DeletedCount: len(req.IDs),
			Timestamp:    time.Now().UnixNano(),
			Success:      true,
		}, nil
	}

	err := v.admit(func() error {
		// The storage delete and its index removal are one step under
		// writeMu; the per-ID fallback below runs after the lock is released.
		v.writeMu.Lock()
		defer v.writeMu.Unlock()
		if err := v.storage.BatchDeleteVectors(ctx, scoped, req.IDs); err != nil {
			return err
		}
		v.removeFromLiveIndex(scoped, req.Namespace, req.IDs)
		return nil
	})
	var closedErr *VectorServiceClosedError
	if errors.As(err, &closedErr) {
		return nil, err
	}
	if err != nil {
		deletedCount := 0
		var failedIDs []uint64

		for _, id := range req.IDs {
			deleteReq := &DeleteVectorRequest{
				Namespace: req.Namespace,
				ID:        id,
			}

			_, deleteErr := v.DeleteVector(ctx, deleteReq)
			if deleteErr != nil {
				failedIDs = append(failedIDs, id)
			} else {
				deletedCount++
			}
		}

		if v.metrics != nil {
			v.metrics.operationDuration.With("batch_delete").Observe(time.Since(start).Seconds())
		}

		return &BatchDeleteVectorsResponse{
			DeletedCount: deletedCount,
			FailedIDs:    failedIDs,
			Timestamp:    time.Now().UnixNano(),
			Success:      len(failedIDs) == 0,
		}, nil
	}

	if v.metrics != nil {
		v.metrics.operationDuration.With("batch_delete").Observe(time.Since(start).Seconds())
	}

	return &BatchDeleteVectorsResponse{
		DeletedCount: len(req.IDs),
		FailedIDs:    nil,
		Timestamp:    time.Now().UnixNano(),
		Success:      true,
	}, nil
}

// removeFromLiveIndex drops ids from the namespace's live HNSW index after
// storage has deleted them and moves the delete metrics, as DeleteVector does
// for one ID. A failed index removal is logged and the rest go on. Callers
// hold v.mu read-locked with v.closed checked (v.admit).
func (v *vectorService) removeFromLiveIndex(scoped, namespace string, ids []uint64) {
	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists {
		for _, id := range ids {
			if err := index.Delete(id); err != nil {
				v.logger.WithFields(map[string]interface{}{
					"namespace": namespace,
					"id":        id,
					"error":     err,
				}).Warn("failed to delete vector from HNSW index")
			}
		}
	}

	if v.metrics != nil {
		n := float64(len(ids))
		v.metrics.vectorsDeleted.Add(n)
		v.metrics.vectorCount.WithLabels(namespaceMetricLabels(scoped)).Sub(n)
	}
}

// ListVectors returns vectors in a namespace with pagination.
func (v *vectorService) ListVectors(ctx context.Context, req *ListVectorsRequest) (*ListVectorsResponse, error) {
	start := time.Now()

	if req == nil {
		return nil, &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return nil, &InvalidVectorError{Reason: "namespace is required"}
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	limit := req.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	// The cursor is the decimal ID the next page starts at: the previous
	// page's last ID plus one. Paging by ID rather than by position keeps a
	// vector written or deleted between pages from shifting the rest.
	var fromID uint64
	if req.Cursor != "" {
		parsed, parseErr := strconv.ParseUint(req.Cursor, 10, 64)
		if parseErr != nil {
			return nil, &InvalidVectorError{Reason: "cursor is not one this service returned"}
		}
		fromID = parsed
	}

	// One vector past the page tells whether another page follows.
	scanOpts := &vector.ScanOptions{Limit: limit + 1, FromID: fromID}
	var (
		namespaceInfo *vector.NamespaceInfo
		vectors       []*vector.VectorValue
	)
	err := v.admit(func() error {
		var err error
		namespaceInfo, err = v.storage.GetNamespaceInfo(ctx, scoped)
		if err != nil {
			return vectorStorageError("find namespace", req.Namespace, 0, err)
		}
		vectors, err = v.storage.ScanNamespace(ctx, scoped, scanOpts)
		if err != nil {
			return vectorStorageError("list vectors", req.Namespace, 0, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var nextCursor string
	if len(vectors) > limit {
		vectors = vectors[:limit]
		if lastID := vectors[limit-1].ID; lastID != math.MaxUint64 {
			nextCursor = strconv.FormatUint(lastID+1, 10)
		}
	}

	result := make([]*VectorData, len(vectors))
	for i, vec := range vectors {
		var metadata map[string]interface{}
		if req.IncludeMetadata && vec.Metadata != nil {
			metadata = make(map[string]interface{})
			for k, val := range vec.Metadata {
				metadata[k] = val
			}
		}

		var embeddingData []float32
		if req.IncludeVectors {
			embeddingData = vec.Embedding
		}

		result[i] = &VectorData{
			ID:        vec.ID,
			Vector:    embeddingData,
			Metadata:  metadata,
			Version:   vec.Version,
			CreatedAt: vec.CreatedAt,
			UpdatedAt: vec.UpdatedAt,
		}
	}

	if v.metrics != nil {
		v.metrics.operationDuration.With("list_vectors").Observe(time.Since(start).Seconds())
	}

	return &ListVectorsResponse{
		Vectors:    result,
		NextCursor: nextCursor,
		TotalCount: namespaceInfo.VectorCount,
		Timestamp:  time.Now().UnixNano(),
	}, nil
}

// vectorNamespacePatcher is a vector store that merges a namespace patch
// (the index-config and metadata keys a request sets) into the committed
// namespace record at apply time (hostVectorStorage). UpdateNamespace uses
// it instead of writing the whole merged record.
type vectorNamespacePatcher interface {
	PatchNamespace(ctx context.Context, namespace string, indexConfig, metadata map[string]string, updatedAt int64) error
}

// vectorMetadataUpdater is a vector store that applies a metadata-only
// update itself, merging against the committed record at apply time
// (hostVectorStorage). UpdateMetadata uses it instead of a read and an
// upsert of the whole vector.
type vectorMetadataUpdater interface {
	UpdateVectorMetadata(ctx context.Context, namespace string, id uint64, metadata map[string]string, merge bool, deleteKeys []string, updatedAt int64) error
}

// UpdateMetadata updates only the metadata of a vector without modifying the vector values.
func (v *vectorService) UpdateMetadata(ctx context.Context, req *UpdateVectorMetadataRequest) (*UpdateVectorMetadataResponse, error) {
	start := time.Now()

	if req == nil {
		return nil, &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return nil, &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.ID == 0 {
		return nil, &InvalidVectorError{Reason: "vector ID is required"}
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.closed {
		return nil, &VectorServiceClosedError{}
	}

	// The read of the stored vector and the write of its new metadata are
	// one step under writeMu, so a concurrent upsert or metadata update of
	// the ID cannot land between them and be overwritten.
	v.writeMu.Lock()
	defer v.writeMu.Unlock()

	// A replicated store applies the update itself: the merge runs against
	// the committed record at apply time and the embedding is never read
	// or re-sent, so another service instance's upsert or delete of the ID
	// committed after this call started is never reverted (writeMu only
	// orders writers inside this instance).
	if updater, ok := v.storage.(vectorMetadataUpdater); ok {
		var deleteKeys []string
		if req.MergeMetadata {
			deleteKeys = req.DeleteKeys
		}
		now := time.Now().UnixNano()
		if err := updater.UpdateVectorMetadata(ctx, scoped, req.ID, convertToStringMap(req.Metadata), req.MergeMetadata, deleteKeys, now); err != nil {
			return nil, vectorStorageError("update vector metadata", req.Namespace, req.ID, err)
		}
		if v.metrics != nil {
			v.metrics.operationDuration.With("update_metadata").Observe(time.Since(start).Seconds())
		}
		return &UpdateVectorMetadataResponse{ID: req.ID, Version: 1, Timestamp: now, Success: true}, nil
	}

	existingVector, err := v.storage.GetVector(ctx, scoped, req.ID)
	if err != nil {
		return nil, vectorStorageError("find vector", req.Namespace, req.ID, err)
	}

	var newMetadata map[string]interface{}
	if req.MergeMetadata {
		newMetadata = make(map[string]interface{})
		if existingVector.Metadata != nil {
			for k, val := range existingVector.Metadata {
				newMetadata[k] = val
			}
		}
		for k, val := range req.Metadata {
			newMetadata[k] = val
		}
		for _, key := range req.DeleteKeys {
			delete(newMetadata, key)
		}
	} else {
		newMetadata = req.Metadata
	}

	upsertReq := &UpsertVectorRequest{
		Namespace: req.Namespace,
		ID:        req.ID,
		Vector:    existingVector.Embedding,
		Metadata:  newMetadata,
	}

	if err := v.validateUpsertVectorRequest(upsertReq); err != nil {
		return nil, err
	}
	resp, err := v.upsertVectorLocked(ctx, scoped, upsertReq)
	if err != nil {
		return nil, err
	}

	if v.metrics != nil {
		v.metrics.operationDuration.With("update_metadata").Observe(time.Since(start).Seconds())
	}

	return &UpdateVectorMetadataResponse{
		ID:        req.ID,
		Version:   resp.Version,
		Timestamp: resp.Timestamp,
		Success:   true,
	}, nil
}

// SearchByID finds similar vectors using an existing vector's ID as the query.
func (v *vectorService) SearchByID(ctx context.Context, req *SearchByIDRequest) (*SearchByIDResponse, error) {
	start := time.Now()

	if req == nil {
		return nil, &InvalidVectorError{Reason: "request cannot be nil"}
	}
	if req.Namespace == "" {
		return nil, &InvalidVectorError{Reason: "namespace is required"}
	}
	if req.ID == 0 {
		return nil, &InvalidVectorError{Reason: "source vector ID is required"}
	}
	if req.K <= 0 {
		return nil, &InvalidVectorError{Reason: "k must be positive"}
	}

	scoped := scopedFromContext(ctx, req.Namespace)

	var sourceVector *vector.VectorValue
	err := v.admit(func() error {
		var err error
		sourceVector, err = v.storage.GetVector(ctx, scoped, req.ID)
		if err != nil {
			return vectorStorageError("find source vector", req.Namespace, req.ID, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	k := req.K
	if req.ExcludeSelf {
		k++
	}

	searchReq := &SearchSimilarRequest{
		Namespace:       req.Namespace,
		QueryVector:     sourceVector.Embedding,
		K:               k,
		EfSearch:        req.EfSearch,
		MinScore:        req.MinScore,
		IncludeVectors:  req.IncludeVectors,
		IncludeMetadata: req.IncludeMetadata,
		MetadataFilter:  req.MetadataFilter,
		Consistency:     req.Consistency,
	}

	searchResp, err := v.SearchSimilar(ctx, searchReq)
	if err != nil {
		return nil, err
	}

	var results []*VectorSearchResult
	if req.ExcludeSelf {
		for _, result := range searchResp.Results {
			if result.ID != req.ID {
				results = append(results, result)
			}
		}
		if len(results) > req.K {
			results = results[:req.K]
		}
	} else {
		results = searchResp.Results
	}

	if v.metrics != nil {
		v.metrics.operationDuration.With("search_by_id").Observe(time.Since(start).Seconds())
	}

	return &SearchByIDResponse{
		SourceID:      req.ID,
		Results:       results,
		Timestamp:     time.Now().UnixNano(),
		QueryDuration: searchResp.QueryDuration,
	}, nil
}
