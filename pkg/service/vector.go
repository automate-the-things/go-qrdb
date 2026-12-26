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
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/util/metrics"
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
	writeMu sync.Mutex
	// indexBuilds holds every index being built from a storage scan. A
	// vector write records its IDs in the builds of its namespace, so a
	// build can apply them before it goes live. Guarded by writeMu.
	indexBuilds    map[*indexBuild]struct{}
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

	// homes resolves an isolated tenant's home store; routed sends every
	// per-namespace storage call to the store storageFor picks, and
	// homeStores caches one vector view per isolated tenant.
	homes  atomic.Pointer[tenantHomeResolverBox]
	routed vector.Storage
	// homeWriteHook, when set, runs after a home namespace's storage write
	// and before its index step (noteHomeWrite): a test-only seam, nil in
	// production.
	homeWriteHook func(scoped string)
	homeMu        sync.Mutex
	homeStores    map[string]*tenantVectorHome
	// homeSeeded records, under homeMu, the tenants whose home-store vector
	// counts the metrics were seeded from, so a store re-opened or not
	// cacheable is never counted twice.
	homeSeeded map[string]bool
	// homeGens records, under indexMu, the home-store write generation each cached home-namespace index reflects.
	homeGens map[string]homeIndexGeneration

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

	// nsWriteMu guards nsWriteLocks, which maps a scoped namespace to the
	// mutex that serialises its local (non-Raft) writes; see
	// lockNamespaceWrites. Writers share the reclaim lock above, so that
	// lock cannot order two writers. As with nsLocks, an entry outlives a
	// drop of its namespace: removing it while a writer still held it would
	// let a writer to a re-created namespace of the same name take a fresh
	// mutex and run beside it.
	nsWriteMu    sync.Mutex
	nsWriteLocks map[string]*sync.Mutex
}

// lockNamespaceWrites serialises the local (non-Raft) writes to one scoped
// namespace, so the read that decides a write's vector-count delta and the
// write itself are one step: two concurrent upserts of the same new id
// cannot both read it absent and each add one to the gauge, nor two
// deletes of one stored id each take one away. A Raft-path write needs no
// such lock, since the state machine applies the log in order and reports
// the change each entry made (see proposeToRaft).
func (v *vectorService) lockNamespaceWrites(scoped string) (unlock func()) {
	v.nsWriteMu.Lock()
	if v.nsWriteLocks == nil {
		v.nsWriteLocks = make(map[string]*sync.Mutex)
	}
	lock, ok := v.nsWriteLocks[scoped]
	if !ok {
		lock = &sync.Mutex{}
		v.nsWriteLocks[scoped] = lock
	}
	v.nsWriteMu.Unlock()
	lock.Lock()
	return lock.Unlock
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

// RetiredVectorSweeper finishes the sweeps of vector namespaces a delete
// already removed from the registry but did not finish emptying (a sweep
// that timed out or failed part-way). ListNamespaces no longer lists such a
// namespace, so KeyspaceReclaimService calls it on every reclamation pass:
// a retried DROP then removes the leftover vectors, not only the listed
// namespaces.
type RetiredVectorSweeper interface {
	// SweepRetiredNamespaces finishes every pending sweep of a namespace
	// of the caller's tenant whose logical name starts with prefix.
	SweepRetiredNamespaces(ctx context.Context, prefix string) error
}

var _ RetiredVectorSweeper = (*vectorService)(nil)

// SweepRetiredNamespaces implements RetiredVectorSweeper on the store the
// caller's tenant uses.
func (v *vectorService) SweepRetiredNamespaces(ctx context.Context, prefix string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return &VectorServiceClosedError{}
	}
	sw, ok := v.routed.(retiredSweeper)
	if !ok {
		return nil
	}
	if err := sw.SweepRetiredUnder(ctx, scopedFromContext(ctx, prefix)); err != nil {
		return vectorStorageError("sweep retired namespaces", prefix, 0, err)
	}
	return nil
}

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

	// The two gauges carry one series per tenant, summing the tenant's
	// namespaces, so each namespace's share is tracked here, keyed by the
	// scoped namespace name: a change applies only its delta to the
	// tenant series, and a namespace delete subtracts exactly the share
	// the gauge holds for it.
	nsMu         sync.Mutex
	nsVectors    map[string]float64
	nsIndexBytes map[string]float64
}

// addVectors changes a scoped namespace's vector count by delta and applies
// the same delta to its tenant's vector_count series.
func (m *vectorServiceMetrics) addVectors(scoped string, delta float64) {
	m.nsMu.Lock()
	defer m.nsMu.Unlock()
	m.nsVectors[scoped] += delta
	m.vectorCount.WithLabels(tenantMetricLabels(scoped)).Add(delta)
}

// setIndexBytes records a scoped namespace's index size estimate and moves
// its tenant's index_size_bytes series by the change from the last value.
func (m *vectorServiceMetrics) setIndexBytes(scoped string, bytes float64) {
	m.nsMu.Lock()
	defer m.nsMu.Unlock()
	delta := bytes - m.nsIndexBytes[scoped]
	m.nsIndexBytes[scoped] = bytes
	m.indexSizeBytes.WithLabels(tenantMetricLabels(scoped)).Add(delta)
}

// dropNamespace removes a deleted scoped namespace's share from both tenant
// series and forgets it.
func (m *vectorServiceMetrics) dropNamespace(scoped string) {
	m.nsMu.Lock()
	defer m.nsMu.Unlock()
	labels := tenantMetricLabels(scoped)
	m.vectorCount.WithLabels(labels).Sub(m.nsVectors[scoped])
	m.indexSizeBytes.WithLabels(labels).Sub(m.nsIndexBytes[scoped])
	delete(m.nsVectors, scoped)
	delete(m.nsIndexBytes, scoped)
}

// dropAll subtracts every namespace share this service holds from its
// tenant series and forgets them, so the process-wide gauges no longer
// carry a closed service. A second call finds the maps empty and subtracts
// nothing.
func (m *vectorServiceMetrics) dropAll() {
	m.nsMu.Lock()
	defer m.nsMu.Unlock()
	for scoped, count := range m.nsVectors {
		m.vectorCount.WithLabels(tenantMetricLabels(scoped)).Sub(count)
	}
	for scoped, bytes := range m.nsIndexBytes {
		m.indexSizeBytes.WithLabels(tenantMetricLabels(scoped)).Sub(bytes)
	}
	clear(m.nsVectors)
	clear(m.nsIndexBytes)
}

// estimateIndexSizeBytes estimates the in-memory size of an HNSW index from
// its stats: per node, the fixed node overhead, the float32 vector and the
// neighbour IDs over every layer. Zero for a nil or empty index.
func estimateIndexSizeBytes(index interfaces.HNSWIndex) uint64 {
	if index == nil {
		return 0
	}
	stats := index.GetStats()
	if stats == nil {
		return 0
	}
	nodes, dims := stats.NodeCount, stats.Dimensions
	if nodes <= 0 || dims < 0 {
		return 0
	}
	const baseNodeOverhead = 8 + 8 + 24 + 48 // 88 bytes

	vectorDataSize := uint64(dims) * 4

	maxLayers := stats.MaxLayer + 1
	if maxLayers < 1 {
		maxLayers = 1
	}
	connectionDataSize := uint64(stats.AvgConnections * float64(maxLayers) * 8)

	perNodeSize := uint64(baseNodeOverhead) + vectorDataSize + connectionDataSize

	return uint64(nodes) * perNodeSize
}

// refreshIndexSizeMetric sets the index_size_bytes share of a scoped
// namespace from its current index. Callers must not hold indexMu.
func (v *vectorService) refreshIndexSizeMetric(scoped string) {
	if v.metrics == nil {
		return
	}
	v.indexMu.RLock()
	index := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()
	v.metrics.setIndexBytes(scoped, float64(estimateIndexSizeBytes(index)))
}

// vectorStored reports whether storage holds vector id in the scoped
// namespace. The vector_count gauge moves only for ids whose stored state
// a write changes: an upsert of a stored id and a delete of a missing id
// leave the count where it is.
func (v *vectorService) vectorStored(ctx context.Context, scoped string, id uint64) bool {
	vec, err := v.routed.GetVector(ctx, scoped, id)
	return err == nil && vec != nil
}

// storedVectorIDs counts the distinct ids of a batch and how many of them
// storage already holds in the scoped namespace: a batch upsert adds
// distinct-stored vectors, a batch delete removes stored.
func (v *vectorService) storedVectorIDs(ctx context.Context, scoped string, ids []uint64) (distinct, stored int) {
	seen := make(map[uint64]struct{}, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if v.vectorStored(ctx, scoped, id) {
			stored++
		}
	}
	return len(seen), stored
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

// tenantMetricLabels returns Prometheus label values for the two GaugeVecs
// (vectorCount, indexSizeBytes) keyed by a physical (scoped) namespace name.
// The only label is "tenant", the owner tenant ID taken from the scope prefix.
// The namespace name is never a label value: a tenant's namespace names are
// tenant data and must not reach a /metrics scrape (strict-tenant-isolation
// phase 10), so the gauges aggregate over every namespace a tenant owns.
func tenantMetricLabels(physical string) prometheus.Labels {
	tenantID, _ := unscopedNamespace(physical)
	return prometheus.Labels{"tenant": tenantID}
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
	fields := map[string]*int{
		"m":               &config.M,
		"ef_construction": &config.EfConstruction,
		"ef_search":       &config.EfSearch,
	}
	for name, field := range fields {
		raw, ok := params[name]
		if !ok {
			continue
		}
		if _, err := fmt.Sscanf(raw, "%d", field); err != nil {
			v.logger.WithFields(map[string]interface{}{
				"parameter": name,
				"value":     raw,
				"error":     err,
			}).Warn("failed to parse index parameter")
			continue
		}
		if name == "m" {
			config.MMax = config.M * 2
		}
	}
}

// NewVectorService creates a new vector service implementation.
func NewVectorService(
	storage vector.Storage,
	logger interfaces.Logger,
	opts ...VectorServiceOption,
) (VectorService, error) {
	if storage == nil {
		return nil, &api.RequiredFieldError{Field: "storage"}
	}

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
		homeStores:     make(map[string]*tenantVectorHome),
		homeSeeded:     make(map[string]bool),
	}
	svc.routed = &tenantRoutedVectorStorage{v: svc}
	svc.bgCtx, svc.bgCancel = context.WithCancel(context.Background())

	// Apply functional options
	for _, opt := range opts {
		opt(svc)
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
// idempotent. Close takes the service's contributions away from the
// process-wide tenant vector count and index size gauges, once in total.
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

	// No background job runs and no write is admitted past closed, so the
	// gauge shares are final; dropAll takes them away exactly once across
	// all Close calls.
	if v.metrics != nil {
		v.metrics.dropAll()
	}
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
		nsVectors:    make(map[string]float64),
		nsIndexBytes: make(map[string]float64),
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
			Help:      "Size of a tenant's HNSW indexes in bytes",
		}, []string{"tenant"}),

		vectorCount: metrics.NewGaugeVec(metrics.GaugeOpts{
			Namespace: "qrdb",
			Subsystem: "vector",
			Name:      "vector_count",
			Help:      "Number of vectors a tenant holds, over all its namespaces",
		}, []string{"tenant"}),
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
		if _, err := v.ensureNamespaceIndexFrom(ctx, v.storage, ns.Name, false); err != nil {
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

		v.seedNamespaceMetrics(ctx, v.storage, &ns)
	}

	return nil
}

// seedNamespaceMetrics adds ns's stored vector count from st to the vector
// count gauge and refreshes its index-size gauge. The metrics carry the
// logical namespace name and tenant label, so no scoped key (containing
// \x1f) appears in emitted label values. The seed is the stored count:
// ListNamespaces returns the record as created, whose VectorCount no write
// updates, while GetNamespaceInfo overlays the live count.
func (v *vectorService) seedNamespaceMetrics(ctx context.Context, st vector.Storage, ns *vector.NamespaceInfo) {
	if v.metrics == nil || ns == nil {
		return
	}
	stored := ns.VectorCount
	if info, err := st.GetNamespaceInfo(ctx, ns.Name); err == nil && info != nil {
		stored = info.VectorCount
	}
	v.metrics.addVectors(ns.Name, float64(stored))
	v.refreshIndexSizeMetric(ns.Name)
}

// ensureHNSWIndex ensures that an HNSW index exists for the given namespace.
func (v *vectorService) ensureHNSWIndex(ctx context.Context, namespace string) (interfaces.HNSWIndex, error) {
	// A cached index is served only to a tenant its home store admits, as an uncached one is.
	return v.ensureNamespaceIndex(ctx, namespace, false)
}

// ensureHNSWIndexLocked is ensureHNSWIndex for a caller that holds writeMu.
func (v *vectorService) ensureHNSWIndexLocked(ctx context.Context, namespace string) (interfaces.HNSWIndex, error) {
	return v.ensureNamespaceIndex(ctx, namespace, true)
}

// ensureNamespaceIndex returns namespace's live index: the one homeIndex
// keeps for a namespace in a tenant's home store, and otherwise the one
// ensureNamespaceIndexFrom builds. writeLocked says whether the caller holds
// writeMu.
func (v *vectorService) ensureNamespaceIndex(ctx context.Context, namespace string, writeLocked bool) (interfaces.HNSWIndex, error) {
	st, err := v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, err
	}
	if home, ok := st.(generationStorage); ok && st != v.storage {
		return v.homeIndex(ctx, home, namespace)
	}
	return v.ensureNamespaceIndexFrom(ctx, st, namespace, writeLocked)
}

// ensureNamespaceIndexFrom returns namespace's live index, building it from
// st when there is none. A build whose scan fails or is cancelled returns
// the error and leaves no index, so the next call builds again. writeLocked
// says whether the caller holds writeMu.
func (v *vectorService) ensureNamespaceIndexFrom(ctx context.Context, st vector.Storage, namespace string, writeLocked bool) (interfaces.HNSWIndex, error) {
	// First check if index already exists
	v.indexMu.RLock()
	index, exists := v.hnswIndexes[namespace]
	v.indexMu.RUnlock()

	if exists {
		return index, nil
	}

	build, err := v.newLazyBuild(ctx, st, namespace)
	if err != nil {
		return nil, err
	}

	var live interfaces.HNSWIndex
	if writeLocked {
		// No vector write can run beside this build.
		if err := v.scanIntoBuild(ctx, build, nil); err != nil {
			return nil, err
		}
		live, err = v.publishIndexLocked(ctx, build, false)
	} else {
		v.startIndexBuild(build)
		defer v.endIndexBuild(build)
		if err := v.scanIntoBuild(ctx, build, nil); err != nil {
			return nil, err
		}
		live, err = v.finishIndexBuild(ctx, build, false)
	}
	if err != nil {
		return nil, err
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": namespace,
		"vectors":   live.Count(),
	}).Info("lazily created index for namespace")

	return live, nil
}

const (
	// indexBuildPageSize is the number of vectors a build scans at a time.
	indexBuildPageSize = 1000

	// indexBuildFinalReplay is the number of recorded IDs a build applies
	// while it holds writeMu. A longer record is first shortened without
	// the lock, in at most indexBuildCatchUpRounds rounds, so vector writes
	// do not wait for it.
	indexBuildFinalReplay   = 64
	indexBuildCatchUpRounds = 8
)

// indexBuild is an index being filled from a storage scan while writes to
// its namespace go on.
type indexBuild struct {
	namespace string // scoped
	index     interfaces.HNSWIndex

	// st is the store the build reads.
	st vector.Storage

	// insert adds a vector to index; an error it returns fails the build.
	insert func(id uint64, embedding []float32) error

	// written holds the IDs written or deleted since the build last applied
	// them. Guarded by vectorService.writeMu.
	written map[uint64]struct{}

	// dropped is set when the namespace is deleted during the build.
	// Guarded by vectorService.writeMu.
	dropped bool
}

// startIndexBuild registers build. Every write that finished before it
// returns is in storage for the scan to find; every later one is recorded.
func (v *vectorService) startIndexBuild(build *indexBuild) {
	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	if v.indexBuilds == nil {
		v.indexBuilds = make(map[*indexBuild]struct{})
	}
	v.indexBuilds[build] = struct{}{}
}

// endIndexBuild stops recording writes for build.
func (v *vectorService) endIndexBuild(build *indexBuild) {
	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	delete(v.indexBuilds, build)
}

// recordWriteLocked notes ids in every build of namespace. The caller holds
// writeMu and calls it before the storage write, so a write that reports an
// error after taking effect is recorded too.
func (v *vectorService) recordWriteLocked(namespace string, ids ...uint64) {
	for build := range v.indexBuilds {
		if build.namespace != namespace {
			continue
		}
		if build.written == nil {
			build.written = make(map[uint64]struct{}, len(ids))
		}
		for _, id := range ids {
			build.written[id] = struct{}{}
		}
	}
}

// dropIndexLocked removes namespace's live index and marks its running
// builds, so none of them goes live, not even for a namespace created again
// under the same name. The caller holds writeMu.
func (v *vectorService) dropIndexLocked(namespace string) {
	for build := range v.indexBuilds {
		if build.namespace == namespace {
			build.dropped = true
		}
	}
	v.indexMu.Lock()
	delete(v.hnswIndexes, namespace)
	delete(v.homeGens, namespace)
	v.indexMu.Unlock()
}

// scanIntoBuild inserts every stored vector of the build's namespace into its
// index. onInserted, when not nil, is called after each one.
func (v *vectorService) scanIntoBuild(ctx context.Context, build *indexBuild, onInserted func()) error {
	opts := &vector.ScanOptions{Limit: indexBuildPageSize}

	// Page by ID: each page starts one past the previous page's last ID, so a
	// vector written during the build cannot shift the rest of the walk.
	for {
		// Close cancels an async rebuild's context; stop between pages
		// rather than scan storage its owner is about to close.
		if err := ctx.Err(); err != nil {
			return err
		}
		vecs, err := build.st.ScanNamespace(ctx, build.namespace, opts)
		if err != nil {
			return err
		}

		for _, vec := range vecs {
			if err := build.insert(vec.ID, vec.Embedding); err != nil {
				return err
			}
			if onInserted != nil {
				onInserted()
			}
		}

		if len(vecs) < opts.Limit {
			return nil
		}
		lastID := vecs[len(vecs)-1].ID
		if lastID == math.MaxUint64 {
			return nil
		}
		opts.FromID = lastID + 1
	}
}

// finishIndexBuild applies the writes recorded during the scan and makes the
// index live. It returns the live index.
func (v *vectorService) finishIndexBuild(ctx context.Context, build *indexBuild, replace bool) (interfaces.HNSWIndex, error) {
	for range indexBuildCatchUpRounds {
		written := v.takeLongRecord(build)
		if written == nil {
			break
		}
		if err := v.replayWrites(ctx, build, written); err != nil {
			return nil, err
		}
	}

	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	if err := v.replayWrites(ctx, build, build.written); err != nil {
		return nil, err
	}
	return v.publishIndexLocked(ctx, build, replace)
}

// takeLongRecord takes the build's recorded IDs when there are too many to
// apply under writeMu, and returns nil otherwise.
func (v *vectorService) takeLongRecord(build *indexBuild) map[uint64]struct{} {
	v.writeMu.Lock()
	defer v.writeMu.Unlock()
	if len(build.written) <= indexBuildFinalReplay {
		return nil
	}
	written := build.written
	build.written = nil
	return written
}

// replayWrites brings each of ids in the build's index to its stored state.
func (v *vectorService) replayWrites(ctx context.Context, build *indexBuild, ids map[uint64]struct{}) error {
	for id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		vec, err := build.st.GetVector(ctx, build.namespace, id)
		if err != nil && !errors.Is(err, vector.ErrVectorNotFound) {
			return err
		}
		// An HNSW index refuses an ID it already holds, so the scanned
		// value goes first.
		if delErr := build.index.Delete(id); delErr != nil && !errors.Is(delErr, hnsw.ErrNotFound) {
			return delErr
		}
		if err != nil {
			continue // deleted
		}
		if err := build.insert(id, vec.Embedding); err != nil {
			return err
		}
	}
	return nil
}

// publishIndexLocked makes the build's index live, unless its namespace is
// gone. With replace unset an index that went live meanwhile is kept. It
// returns the live index. The caller holds writeMu.
func (v *vectorService) publishIndexLocked(ctx context.Context, build *indexBuild, replace bool) (interfaces.HNSWIndex, error) {
	if build.dropped {
		return nil, vector.ErrNamespaceNotFound
	}
	// A delete another node proposed reaches storage without passing
	// through this service.
	if _, err := build.st.GetNamespaceInfo(ctx, build.namespace); err != nil {
		return nil, err
	}

	v.indexMu.Lock()
	defer v.indexMu.Unlock()
	if live, exists := v.hnswIndexes[build.namespace]; exists && !replace {
		return live, nil
	}
	v.hnswIndexes[build.namespace] = build.index
	return build.index, nil
}

// newLazyBuild returns a build of namespace's index from the vectors st holds,
// with nothing scanned yet. A stored vector the index refuses is skipped, as
// it is on a live write: failing instead would make the whole namespace
// unsearchable.
func (v *vectorService) newLazyBuild(ctx context.Context, st vector.Storage, namespace string) (*indexBuild, error) {
	info, err := st.GetNamespaceInfo(ctx, namespace)
	if err != nil {
		return nil, err
	}

	if err := checkStoredGeometry(namespace, info); err != nil {
		return nil, err
	}

	newIndex, err := v.newNamespaceIndex(info, nil)
	if err != nil {
		return nil, &api.OperationFailedError{Operation: "create namespace index", Cause: err}
	}

	return &indexBuild{namespace: namespace, st: st, index: newIndex, insert: func(id uint64, embedding []float32) error {
		if err := newIndex.Insert(id, embedding); err != nil {
			v.logger.WithFields(map[string]interface{}{
				"namespace": namespace,
				"vector_id": id,
				"error":     err,
			}).Warn("failed to insert vector into HNSW index")
		}
		return nil
	}}, nil
}

// =============================================================================
// Tenant Validation Helpers
// =============================================================================

// validateTenantCreate enforces strict isolation on namespace creation.
// Under a strict cluster floor a create whose context binds no tenant is
// rejected: it would otherwise fall back to the system tenant. A context
// that binds a tenant, the system tenant included (a node without request
// authentication acts for it by composition), names whose namespace it is.
func (v *vectorService) validateTenantCreate(ctx context.Context) error {
	if _, bound := tenant.IDFromContext(ctx); bound {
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
	if home, ok := errors.AsType[*TenantVectorHomeError](err); ok {
		return home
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

// proposeToRaft proposes a vector command to Raft for consensus and returns
// the committed entry's Result.Value: for an upsert, delete or batch upsert,
// the change it made to the stored vector count. With no Raft node it
// proposes nothing and returns 0.
func (v *vectorService) proposeToRaft(ctx context.Context, cmd *statemachine.VectorCommand) (uint64, error) {
	return v.proposeToRaftResult(ctx, cmd, nil)
}

// proposeToRaftResult is proposeToRaft that also stores the accepted
// state-machine result in out (when out is non-nil), for a caller that reads
// what the apply reported, such as whether an upsert created the vector.
func (v *vectorService) proposeToRaftResult(ctx context.Context, cmd *statemachine.VectorCommand, out *sm.Result) (uint64, error) {
	if v.raftNode == nil {
		return 0, nil
	}

	// The stored-count rule changes how apply counts vectors, so a command
	// carries it only once every replica of the shard applies it alike.
	cmd.StoredCount = v.vectorStoredCountEnabled()

	cmdBytes, err := cmd.Encode()
	if err != nil {
		return 0, &EncodeRequestError{Err: err}
	}

	result, err := v.raftNode.SyncPropose(ctx, v.shardID, cmdBytes)
	if err != nil {
		return 0, translateProposeError(err)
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
		return 0, &VectorOperationError{Op: fmt.Sprintf("raft proposal (result type %T carries no readable state-machine outcome)", result)}
	}
	if resultErr := checkResultError(smResult); resultErr != nil {
		return 0, resultErr
	}
	if out != nil {
		*out = smResult
	}

	// Result.Value of an upsert, delete or batch upsert is the change that
	// entry made to the stored vector count, the same on every replica
	// since each applies the log in order; the caller moves its gauge by it
	// rather than by a read taken before the proposal, which a concurrent
	// write of the same id can make stale.
	return smResult.Value, nil
}

// vectorStoredCountEnabled reports whether featuregate.VectorStoredCount is
// enabled on the shard, through the gates WithFeatureGates set, else the
// raft node's. A service with neither has every replica running this binary.
func (v *vectorService) vectorStoredCountEnabled() bool {
	gates := v.featureGates
	if gates == nil {
		gates, _ = v.raftNode.(FeatureGatedHost)
	}
	return gates == nil || gates.FeatureEnabled(v.shardID, featuregate.VectorStoredCount)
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
	// Only "not found" lets the create go on: a home that cannot be reached
	// (TenantVectorHomeError) or a failing read refuses it, so it is never
	// created on a store the existence check did not look at.
	existingInfo, err := v.routed.GetNamespaceInfo(ctx, scoped)
	if err == nil && existingInfo != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "already_exists").Inc()
		}
		return nil, &NamespaceExistsError{Namespace: req.Namespace}
	}
	if err != nil && !errors.Is(err, vector.ErrNamespaceNotFound) {
		if v.metrics != nil {
			v.metrics.operationErrors.With("create_namespace", "storage_error").Inc()
		}
		if _, ok := errors.AsType[*TenantVectorHomeError](err); ok {
			return nil, err
		}
		return nil, vectorStorageError("create namespace", req.Namespace, 0, err)
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"scoped":    scoped,
		"tenant":    tenantID,
		"dimension": req.Dimension,
	}).Debug("creating namespace")

	// Propose to Raft if enabled
	if v.raftNode != nil {
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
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

		if _, err := v.proposeToRaft(ctx, cmd); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("create_namespace", "raft_error").Inc()
			}
			return nil, err
		}

		if v.metrics != nil {
			v.metrics.namespacesCreated.Inc()
			v.metrics.addVectors(scoped, 0)
			v.refreshIndexSizeMetric(scoped)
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

	if err := v.routed.CreateNamespace(ctx, info); err != nil {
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
		_ = v.routed.DeleteNamespace(ctx, scoped)
		return nil, &VectorOperationError{Op: "create namespace index", Err: err}
	}

	v.indexMu.Lock()
	v.hnswIndexes[scoped] = index
	v.indexMu.Unlock()

	if v.metrics != nil {
		v.metrics.namespacesCreated.Inc()
		v.metrics.addVectors(scoped, 0)
		v.refreshIndexSizeMetric(scoped)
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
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
	// The request is a patch: storage (or the state machine) applies it to
	// the record its write replaces, so another node's patch of other keys,
	// committed since the read above, is kept. requiresRebuild is the
	// applied merge's.
	update := &vector.NamespaceUpdate{IndexConfig: req.IndexConfig, Metadata: metadata, UpdatedAt: now}
	if req.Dimension != 0 {
		// The check above read the record before the write; this one runs
		// against the record the storage write replaces, so a namespace
		// another node deleted and re-created at another dimension since is
		// refused, as the Raft command path refuses it in its apply.
		want := req.Dimension
		update.Check = func(cur *vector.NamespaceInfo) error {
			if cur.Dimension != want {
				return &DimensionMismatchError{Expected: int(cur.Dimension), Actual: int(want)}
			}
			return nil
		}
	}
	var requiresRebuild bool

	v.logger.WithFields(map[string]interface{}{
		"namespace": req.Namespace,
		"scoped":    scoped,
	}).Debug("updating namespace")

	if v.raftNode != nil {
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		cmd := statemachine.NewUpdateNamespaceCommand(scoped, req.IndexConfig, req.Metadata, v.nodeID)
		cmd.Dimension = req.Dimension
		var result sm.Result
		if _, err := v.proposeToRaftResult(ctx, cmd, &result); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("update_namespace", "raft_error").Inc()
			}
			return nil, err
		}
		// The state machine reports the merge it applied; an apply with no
		// storage behind it reports nothing and changed nothing.
		if len(result.Data) > 0 {
			var applied statemachine.UpdateNamespaceResult
			if err := applied.Decode(result.Data); err != nil {
				return nil, err
			}
			requiresRebuild = applied.RequiresRebuild
		}
	} else if requiresRebuild, err = v.routed.UpdateNamespace(ctx, scoped, update); err != nil {
		if mismatch, ok := errors.AsType[*DimensionMismatchError](err); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("update_namespace", "dimension_mismatch").Inc()
			}
			return nil, mismatch
		}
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
	var vectorsDeleted uint64
	if err == nil {
		vectorsDeleted = info.VectorCount
	}

	// The delete and the removal of the index are one step under writeMu, so
	// an index build either goes live before them or not at all.
	v.writeMu.Lock()
	defer v.writeMu.Unlock()

	if v.raftNode != nil {
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		cmd := statemachine.NewDeleteNamespaceCommand(scoped, v.nodeID)
		if _, err := v.proposeToRaft(ctx, cmd); err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("delete_namespace", "raft_error").Inc()
			}
			return nil, err
		}

		v.dropIndexLocked(scoped)

		if v.metrics != nil {
			v.metrics.namespacesDeleted.Inc()
			v.metrics.dropNamespace(scoped)
		}

		v.logger.WithField("namespace", req.Namespace).Info("namespace deleted successfully via Raft")

		return &DeleteNamespaceResponse{
			Success:        true,
			VectorsDeleted: vectorsDeleted,
			Timestamp:      time.Now().UnixNano(),
		}, nil
	}

	if err := v.routed.DeleteNamespace(ctx, scoped); err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("delete_namespace", "storage_error").Inc()
		}
		return nil, vectorStorageError("delete namespace", req.Namespace, 0, err)
	}

	v.dropIndexLocked(scoped)

	if v.metrics != nil {
		v.metrics.namespacesDeleted.Inc()
		v.metrics.dropNamespace(scoped)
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

	namespaces, err := v.routed.ListNamespaces(ctx)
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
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
	nsInfo, err := v.routed.GetNamespaceInfo(ctx, scoped)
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
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		cmd := statemachine.NewUpsertCommand(scoped, req.ID, req.Vector, req.Metadata, v.nodeID)
		var result sm.Result
		// The proposal and its index insert are one step under writeMu
		// (held by the caller), so a concurrent delete of the ID cannot
		// land between them.
		v.recordWriteLocked(scoped, req.ID)
		// applied is 1 when the committed entry stored a new id and 0 on a
		// re-upsert, as the state machine counted it in log order.
		applied, err := v.proposeToRaftResult(ctx, cmd, &result)
		if err != nil {
			if v.metrics != nil {
				v.metrics.operationErrors.With("upsert_vector", "raft_error").Inc()
			}
			return nil, err
		}

		index, err := v.ensureHNSWIndexLocked(ctx, scoped)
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
			v.metrics.addVectors(scoped, float64(applied))
			v.refreshIndexSizeMetric(scoped)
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
			Created:   statemachine.UpsertCreated(result.Data),
		}, nil
	}

	// The read that decides the gauge delta and the write are one step
	// under the namespace's write lock: a re-upsert of a stored id adds no
	// vector, and two concurrent upserts of one new id add it once.
	unlock := v.lockNamespaceWrites(scoped)
	defer unlock()
	var added float64
	if v.metrics != nil && !v.vectorStored(ctx, scoped, req.ID) {
		added = 1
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
	// writeMu (held by the caller), so of two upserts of a missing ID on this
	// node exactly one reports created and a concurrent delete of the ID
	// cannot land between write and index. Another node sharing a home store
	// is not ordered by writeMu, so on a guarded store the commit itself
	// decides created (and the gauge delta) below.
	created := v.vectorIsNew(ctx, scoped, req.ID)
	v.recordWriteLocked(scoped, req.ID)
	// The write re-validates the namespace record it commits to, so a
	// namespace deleted and re-created since the check above (another
	// replica's, or another dimension) refuses it.
	// A home namespace's index step runs under the generation lock with the
	// write (noteHomeWrite); only a non-home namespace mutates its index here.
	home, committedCreated, decided, err := v.upsertVectorChecked(ctx, scoped, vecValue, func(info *vector.NamespaceInfo) error {
		return checkUpsertNamespace(scoped, info, len(req.Vector))
	}, func(index interfaces.HNSWIndex) error {
		return index.Insert(req.ID, req.Vector)
	})
	if err == nil && decided {
		created = committedCreated
		if v.metrics != nil {
			added = 0
			if created {
				added = 1
			}
		}
	}
	if err != nil {
		if mismatch, ok := errors.AsType[*DimensionMismatchError](err); ok {
			return nil, mismatch
		}
		if geometry, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
			return nil, geometry
		}
		if v.metrics != nil {
			v.metrics.operationErrors.With("upsert_vector", "storage_error").Inc()
		}
		return nil, vectorStorageError("upsert vector", req.Namespace, req.ID, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists && !home {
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
		v.metrics.addVectors(scoped, added)
		v.refreshIndexSizeMetric(scoped)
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
	_, err := v.routed.GetVector(ctx, scoped, id)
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

	vecValue, err := v.routed.GetVector(ctx, scoped, req.ID)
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
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		cmd := statemachine.NewDeleteCommand(scoped, req.ID, v.nodeID)
		// The proposal and its index delete are one step under writeMu.
		v.writeMu.Lock()
		v.recordWriteLocked(scoped, req.ID)
		// applied is 1 when the committed entry removed a stored id and 0
		// when the id was missing, as the state machine counted it.
		applied, err := v.proposeToRaft(ctx, cmd)
		if err != nil {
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
			v.metrics.addVectors(scoped, -float64(applied))
			v.refreshIndexSizeMetric(scoped)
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
	// The read that decides the gauge delta and the delete are one step
	// under the namespace's write lock: a delete of a missing id removes no
	// vector, and two concurrent deletes of one stored id remove it once.
	unlock := v.lockNamespaceWrites(scoped)
	defer unlock()
	var removed float64
	if v.metrics != nil && v.vectorStored(ctx, scoped, req.ID) {
		removed = -1
	}

	v.recordWriteLocked(scoped, req.ID)
	home, err := v.writeVectors(ctx, scoped, func(ctx context.Context, st vector.Storage) error {
		return st.DeleteVector(ctx, scoped, req.ID)
	}, func(index interfaces.HNSWIndex) error {
		return index.Delete(req.ID)
	})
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

	if exists && !home {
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
		v.metrics.addVectors(scoped, removed)
		v.refreshIndexSizeMetric(scoped)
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
	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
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
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		batchIDs := make([]uint64, len(req.Vectors))
		batchVectors := make([][]float32, len(req.Vectors))
		for i, vec := range req.Vectors {
			batchIDs[i] = vec.ID
			batchVectors[i] = vec.Vector
		}

		cmd := statemachine.NewBatchUpsertCommand(scoped, batchIDs, batchVectors, v.nodeID)
		// The proposal and its index inserts are one step under writeMu.
		v.writeMu.Lock()
		v.recordWriteLocked(scoped, ids...)
		// applied is the number of distinct ids the committed entry stored
		// that were not stored before, as the state machine counted them.
		applied, err := v.proposeToRaft(ctx, cmd)
		if err != nil {
			v.writeMu.Unlock()
			if v.metrics != nil {
				v.metrics.operationErrors.With("batch_upsert", "raft_error").Inc()
			}
			return nil, err
		}

		index, err := v.ensureHNSWIndexLocked(ctx, scoped)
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
			v.metrics.addVectors(scoped, float64(applied))
			v.refreshIndexSizeMetric(scoped)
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
	// The read that decides the gauge delta and the write are one step
	// under the namespace's write lock: only distinct ids not yet stored
	// add vectors, and a concurrent write of the same ids cannot make the
	// read stale before this batch lands.
	unlock := v.lockNamespaceWrites(scoped)
	defer unlock()
	var added float64
	if v.metrics != nil {
		distinct, stored := v.storedVectorIDs(ctx, scoped, ids)
		added = float64(distinct - stored)
	}

	v.recordWriteLocked(scoped, ids...)
	// The write re-validates the namespace record it commits to, so a
	// namespace deleted and re-created since the check above (another
	// replica's, or another dimension) refuses the whole batch.
	home, err := v.batchUpsertVectorsChecked(ctx, scoped, vecs, func(info *vector.NamespaceInfo) error {
		if err := checkStoredGeometry(scoped, info); err != nil {
			return err
		}
		return validateBatchDimensions(req.Vectors, info.Dimension)
	}, func(index interfaces.HNSWIndex) error {
		for _, vec := range req.Vectors {
			if err := index.Insert(vec.ID, vec.Vector); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		v.writeMu.Unlock()
		if mismatch, ok := errors.AsType[*DimensionMismatchError](err); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("batch_upsert", "invalid_dimension").Inc()
			}
			return nil, mismatch
		}
		if geometry, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
			return nil, geometry
		}
		if v.metrics != nil {
			v.metrics.operationErrors.With("batch_upsert", "storage_error").Inc()
		}
		return nil, vectorStorageError("batch upsert vectors", req.Namespace, 0, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	if exists && !home {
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
		v.metrics.addVectors(scoped, added)
		v.refreshIndexSizeMetric(scoped)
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

	index, err := v.ensureHNSWIndex(ctx, scoped)
	if err != nil {
		if unsupported, ok := errors.AsType[*UnsupportedNamespaceGeometryError](err); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("search_similar", "unsupported_geometry").Inc()
			}
			return nil, unsupported
		}
		if homeErr, ok := errors.AsType[*TenantVectorHomeError](err); ok {
			if v.metrics != nil {
				v.metrics.operationErrors.With("search_similar", "tenant_home").Inc()
			}
			return nil, homeErr
		}
		typed := vectorStorageError("open namespace index", req.Namespace, 0, err)
		if v.metrics != nil {
			reason := "index_unavailable"
			if _, ok := errors.AsType[*NamespaceNotFoundError](typed); ok {
				reason = "namespace_not_found"
			}
			v.metrics.operationErrors.With("search_similar", reason).Inc()
		}
		return nil, typed
	}

	searchStart := time.Now()
	results, err := index.Search(req.QueryVector, req.K)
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
			vec, err := v.routed.GetVector(ctx, scoped, res.ID)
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

	opts := &vector.ScanOptions{
		Limit:  limit,
		Offset: req.Offset,
	}

	vecs, err := v.routed.ScanByMultipleFilters(ctx, scoped, filters, opts)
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
		ShardID:         req.ShardID,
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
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
			if err := v.performIndexRebuild(bgCtx, jobID, scoped, req.IndexConfig); err != nil {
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

	if err := v.performIndexRebuild(ctx, jobID, scoped, req.IndexConfig); err != nil {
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
func (v *vectorService) performIndexRebuild(ctx context.Context, jobID, namespace string, indexConfig map[string]string) error {
	v.jobMu.RLock()
	job, exists := v.rebuildJobs[jobID]
	v.jobMu.RUnlock()

	if !exists {
		return &VectorJobNotFoundError{Job: "rebuild", ID: jobID}
	}

	err := v.rebuildNamespaceIndex(ctx, job, namespace, indexConfig)

	job.mu.Lock()
	job.Error = err
	job.InProgress = false
	now := time.Now()
	job.CompletedAt = &now
	job.mu.Unlock()

	if err != nil {
		return err
	}

	v.logger.WithFields(map[string]interface{}{
		"namespace": namespace,
		"job_id":    jobID,
	}).Info("index rebuild completed successfully")

	return nil
}

// prepareHomeRebuild returns, for a home-backed namespace, its home store,
// the generation a rebuild started now reflects and the stored namespace
// info, after persisting indexConfig (when set) so a later rebuild from
// the store uses it. It returns a nil store for a namespace on the shared
// storage.
func (v *vectorService) prepareHomeRebuild(ctx context.Context, namespace string, indexConfig map[string]string) (generationStorage, vector.NamespaceVersion, *vector.NamespaceInfo, error) {
	st, err := v.storageForNamespace(ctx, namespace)
	if err != nil {
		return nil, vector.NamespaceVersion{}, nil, err
	}
	home, ok := st.(generationStorage)
	if !ok || st == v.storage {
		return nil, vector.NamespaceVersion{}, nil, nil
	}
	if indexConfig != nil {
		update := &vector.NamespaceUpdate{IndexConfig: indexConfig, UpdatedAt: time.Now().UnixNano()}
		// Build an index from the merged config before persisting it: a
		// config the index refuses (m=0, say) must fail the rebuild with
		// the stored config untouched, or every later search on any node
		// would rebuild from the invalid config and fail.
		current, err := home.GetNamespaceInfo(ctx, namespace)
		if err != nil {
			return nil, vector.NamespaceVersion{}, nil, err
		}
		merged, _ := vector.ApplyNamespaceUpdate(current, update)
		if _, err := v.newNamespaceIndex(merged, nil); err != nil {
			return nil, vector.NamespaceVersion{}, nil, err
		}
		if _, err := home.UpdateNamespace(ctx, namespace, update); err != nil {
			return nil, vector.NamespaceVersion{}, nil, err
		}
	}
	// Read the generation before the stored info and the scan: a write
	// that lands meanwhile moves the generation past it, so the published
	// index is rebuilt on the next search rather than reused stale.
	ver, err := home.Version(ctx, namespace)
	if err != nil {
		return nil, vector.NamespaceVersion{}, nil, err
	}
	info, err := home.GetNamespaceInfo(ctx, namespace)
	if err != nil {
		return nil, vector.NamespaceVersion{}, nil, err
	}
	if err := checkStoredGeometry(namespace, info); err != nil {
		return nil, vector.NamespaceVersion{}, nil, err
	}
	return home, ver, info, nil
}

// publishHomeIndex installs a rebuilt home-namespace index with the
// generation it reflects, so homeIndex reuses it, unless the cache already
// holds an index of this incarnation at a later generation. The caller
// holds indexMu.
func (v *vectorService) publishHomeIndex(namespace string, index interfaces.HNSWIndex, ver vector.NamespaceVersion) {
	if cur, ok := v.hnswIndexes[namespace]; ok {
		if seen, known := v.homeGens[namespace]; known && seen.index == cur &&
			seen.ver.Incarnation == ver.Incarnation && seen.ver.Generation > ver.Generation {
			return
		}
	}
	if v.homeGens == nil {
		v.homeGens = make(map[string]homeIndexGeneration)
	}
	v.hnswIndexes[namespace] = index
	v.homeGens[namespace] = homeIndexGeneration{index: index, ver: ver}
}

// rebuildNamespaceIndex builds a new index from namespace's stored vectors,
// and from the writes that run beside the scan, and replaces the live one.
// On an error the live index stays as it was.
func (v *vectorService) rebuildNamespaceIndex(ctx context.Context, job *RebuildJobState, namespace string, indexConfig map[string]string) error {
	home, ver, homeInfo, err := v.prepareHomeRebuild(ctx, namespace, indexConfig)
	if err != nil {
		return rebuildError("persist index config", job.Namespace, err)
	}
	if home != nil {
		return v.rebuildHomeIndex(ctx, job, home, ver, homeInfo, namespace)
	}

	build := &indexBuild{namespace: namespace, st: v.routed}
	v.startIndexBuild(build)
	defer v.endIndexBuild(build)

	// Read after the build is registered: a namespace deleted and created
	// again before that is rebuilt under its new record.
	info, err := v.routed.GetNamespaceInfo(ctx, namespace)
	if err != nil {
		return vectorStorageError("find namespace", job.Namespace, 0, err)
	}
	build.index, err = v.newNamespaceIndex(info, indexConfig)
	if err != nil {
		return &VectorOperationError{Op: "create new index", Err: err}
	}
	err = v.scanRebuild(ctx, job, build)
	if err != nil {
		return rebuildError("scan vectors", job.Namespace, err)
	}
	if _, err := v.finishIndexBuild(ctx, build, true); err != nil {
		return rebuildError("finish index rebuild", job.Namespace, err)
	}
	v.refreshIndexSizeMetric(namespace)
	return nil
}

// rebuildHomeIndex builds a new index from a home-backed namespace's store
// and publishes it with ver, the generation read before info and the scan,
// so homeIndex reuses it only while no later write reached the home.
func (v *vectorService) rebuildHomeIndex(ctx context.Context, job *RebuildJobState, home generationStorage, ver vector.NamespaceVersion, info *vector.NamespaceInfo, namespace string) error {
	index, err := v.newNamespaceIndex(info, nil)
	if err != nil {
		return &VectorOperationError{Op: "create new index", Err: err}
	}
	if err := v.scanRebuild(ctx, job, &indexBuild{namespace: namespace, st: home, index: index}); err != nil {
		return rebuildError("scan vectors", job.Namespace, err)
	}
	v.indexMu.Lock()
	v.publishHomeIndex(namespace, index, ver)
	v.indexMu.Unlock()
	v.refreshIndexSizeMetric(namespace)
	return nil
}

// scanRebuild fills a rebuild's index from its store, counting each vector in
// job. A vector the index refuses fails the rebuild.
func (v *vectorService) scanRebuild(ctx context.Context, job *RebuildJobState, build *indexBuild) error {
	build.insert = func(id uint64, embedding []float32) error {
		if err := build.index.Insert(id, embedding); err != nil {
			return &VectorOperationError{Op: fmt.Sprintf("insert vector %d into new index", id), Err: err}
		}
		return nil
	}
	return v.scanIntoBuild(ctx, build, func() {
		job.mu.Lock()
		job.VectorsProcessed++
		job.mu.Unlock()
	})
}

// rebuildError types a rebuild's failure: a refused insert already is, and a
// storage error is translated.
func rebuildError(op, namespace string, err error) error {
	if opErr, ok := errors.AsType[*VectorOperationError](err); ok {
		return opErr
	}
	return vectorStorageError(op, namespace, 0, err)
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
	if err != nil {
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
	}

	v.indexMu.RLock()
	index, exists := v.hnswIndexes[scoped]
	v.indexMu.RUnlock()

	var indexCount int64
	var indexSizeBytes uint64
	var memoryUsageBytes uint64

	if exists {
		indexCount = index.Count()
		indexSizeBytes = estimateIndexSizeBytes(index)
		memoryUsageBytes = indexSizeBytes + (indexSizeBytes / 5)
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

	info, err := v.routed.GetNamespaceInfo(ctx, scoped)
	if err != nil {
		if v.metrics != nil {
			v.metrics.operationErrors.With("compact_namespace", "not_found").Inc()
		}
		return nil, vectorStorageError("find namespace", req.Namespace, 0, err)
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

	preStats, _ := v.routed.GetStats(ctx, namespace)
	var preSizeBytes int64
	if preStats != nil {
		preSizeBytes = int64(preStats.SizeBytes) //nolint:gosec // G115: SizeBytes is bounded by storage capacity
	}

	if err := v.routed.Compact(ctx, namespace); err != nil {
		job.mu.Lock()
		job.Error = err
		job.mu.Unlock()
		return &VectorOperationError{Op: "compaction", Err: err}
	}

	postStats, _ := v.routed.GetStats(ctx, namespace)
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
		if err := v.refuseRaftIsolatedHome(ctx, scoped); err != nil {
			return nil, err
		}
		err := v.admit(func() error {
			// The proposal and its index removal are one step under writeMu.
			v.writeMu.Lock()
			defer v.writeMu.Unlock()
			v.recordWriteLocked(scoped, req.IDs...)
			cmd := statemachine.NewBatchDeleteCommand(scoped, req.IDs, v.nodeID)
			// removed is the number of distinct stored ids the committed
			// entry deleted, as the state machine counted them.
			removed, err := v.proposeToRaft(ctx, cmd)
			if err != nil {
				if v.metrics != nil {
					v.metrics.operationErrors.With("batch_delete", "raft_error").Inc()
				}
				return err
			}
			v.removeFromLiveIndex(scoped, req.Namespace, req.IDs)
			if v.metrics != nil {
				v.metrics.addVectors(scoped, -float64(removed))
			}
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

	// The read that decides the gauge delta, the delete and the gauge move
	// are one step under the namespace's write lock: the batch removes only
	// the distinct ids stored now, and a concurrent delete of the same ids
	// cannot take them away from the gauge a second time.
	err := v.admit(func() error {
		// The storage delete and its index removal are one step under
		// writeMu; the per-ID fallback below runs after the lock is released.
		v.writeMu.Lock()
		defer v.writeMu.Unlock()
		unlock := v.lockNamespaceWrites(scoped)
		defer unlock()
		var removed float64
		if v.metrics != nil {
			_, stored := v.storedVectorIDs(ctx, scoped, req.IDs)
			removed = -float64(stored)
		}
		v.recordWriteLocked(scoped, req.IDs...)
		home, err := v.writeVectors(ctx, scoped, func(ctx context.Context, st vector.Storage) error {
			return st.BatchDeleteVectors(ctx, scoped, req.IDs)
		}, func(index interfaces.HNSWIndex) error {
			for _, id := range req.IDs {
				if err := index.Delete(id); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if !home {
			v.removeFromLiveIndex(scoped, req.Namespace, req.IDs)
		} else if v.metrics != nil {
			// The index step ran under the generation lock; the delete
			// counter moves as removeFromLiveIndex moves it.
			v.metrics.vectorsDeleted.Add(float64(len(req.IDs)))
		}
		if v.metrics != nil {
			v.metrics.addVectors(scoped, removed)
		}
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
				ShardID:   req.ShardID,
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
		v.refreshIndexSizeMetric(scoped)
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
// for one ID. A failed index removal is logged and the rest go on. The
// vector_count gauge is the caller's: it moves by the ids the delete removed
// (addVectors), not by len(ids). Callers hold v.mu read-locked with v.closed
// checked (v.admit).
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
		v.metrics.vectorsDeleted.Add(float64(len(ids)))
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
		namespaceInfo, err = v.routed.GetNamespaceInfo(ctx, scoped)
		if err != nil {
			return vectorStorageError("find namespace", req.Namespace, 0, err)
		}
		vectors, err = v.routed.ScanNamespace(ctx, scoped, scanOpts)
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

	// On a guarded store (a tenant home, replicated across its group) the
	// read and the write are one guarded commit, so a concurrent update on
	// another replica is merged rather than overwritten.
	stored, guarded, err := v.updateStoredVector(ctx, scoped, req.ID, func(old *vector.VectorValue) (*vector.VectorValue, error) {
		next := *old
		next.Metadata = convertToStringMap(mergeVectorMetadata(old.Metadata, req))
		next.UpdatedAt = time.Now().UnixNano()
		if err := v.validateUpsertVectorRequest(&UpsertVectorRequest{
			Namespace: req.Namespace,
			ID:        req.ID,
			Vector:    old.Embedding,
			Metadata:  mergeVectorMetadata(old.Metadata, req),
			ShardID:   req.ShardID,
		}); err != nil {
			return nil, err
		}
		return &next, nil
	})
	if guarded {
		if err != nil {
			if invalid, ok := errors.AsType[*InvalidVectorError](err); ok {
				return nil, invalid
			}
			return nil, vectorStorageError("update vector metadata", req.Namespace, req.ID, err)
		}
		if v.metrics != nil {
			v.metrics.operationDuration.With("update_metadata").Observe(time.Since(start).Seconds())
		}
		return &UpdateVectorMetadataResponse{
			ID:        req.ID,
			Version:   stored.Version,
			Timestamp: stored.UpdatedAt,
			Success:   true,
		}, nil
	}

	existingVector, err := v.routed.GetVector(ctx, scoped, req.ID)
	if err != nil {
		return nil, vectorStorageError("find vector", req.Namespace, req.ID, err)
	}

	newMetadata := mergeVectorMetadata(existingVector.Metadata, req)

	upsertReq := &UpsertVectorRequest{
		Namespace: req.Namespace,
		ID:        req.ID,
		Vector:    existingVector.Embedding,
		Metadata:  newMetadata,
		ShardID:   req.ShardID,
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

// mergeVectorMetadata is the metadata req leaves on a vector that holds
// stored: req.Metadata over stored less req.DeleteKeys on a merge, else
// req.Metadata alone.
func mergeVectorMetadata(stored map[string]string, req *UpdateVectorMetadataRequest) map[string]interface{} {
	if !req.MergeMetadata {
		return req.Metadata
	}
	merged := make(map[string]interface{}, len(stored)+len(req.Metadata))
	for k, val := range stored {
		merged[k] = val
	}
	for k, val := range req.Metadata {
		merged[k] = val
	}
	for _, key := range req.DeleteKeys {
		delete(merged, key)
	}
	return merged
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
		sourceVector, err = v.routed.GetVector(ctx, scoped, req.ID)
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
		ShardID:         req.ShardID,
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
