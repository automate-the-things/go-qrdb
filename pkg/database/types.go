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

package database

import (
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// namePattern matches valid database names: alphanumeric characters, hyphens,
// and underscores only. Dots, slashes, spaces, and other special characters
// are rejected.
var namePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// ---------------------------------------------------------------------------
// Backend types
// ---------------------------------------------------------------------------

// BackendType identifies the storage backend used by a database.
type BackendType string

const (
	// BackendMemory uses an in-memory store (non-persistent).
	BackendMemory BackendType = "memory"

	// BackendFile uses a flat-file storage backend.
	BackendFile BackendType = "file"

	// BackendPebble uses PebbleDB for persistent local storage.
	BackendPebble BackendType = "pebble"

	// BackendRaft uses Raft consensus for distributed, replicated storage.
	BackendRaft BackendType = "raft"

	// BackendObjstore keeps the database's data in object storage: the
	// node's go-objstore backend (local, s3, gcs, azure, ...) holds the
	// store's SSTables under a prefix of the database's own, while its WAL
	// and MANIFEST stay in the database's data directory. The node supplies
	// the engine through an ObjstoreOpener (WithObjstoreOpener); a Manager
	// without one refuses the backend with *ObjstoreOpenerRequiredError. It
	// is not a Raft state machine's hot apply path.
	BackendObjstore BackendType = "objstore"
)

// validBackends is the set of recognized backend types, used for O(1) lookup.
var validBackends = map[BackendType]struct{}{
	BackendMemory:   {},
	BackendFile:     {},
	BackendPebble:   {},
	BackendRaft:     {},
	BackendObjstore: {},
}

// Valid reports whether the backend type is recognized.
func (b BackendType) Valid() bool {
	_, ok := validBackends[b]
	return ok
}

// Backends returns every valid BackendType in sorted order: the set Valid
// accepts, so a caller listing the backends cannot drift from it.
func Backends() []BackendType {
	return slices.Sorted(maps.Keys(validBackends))
}

// ---------------------------------------------------------------------------
// Database mode
// ---------------------------------------------------------------------------

// DatabaseMode identifies how a database accesses its storage layer.
type DatabaseMode string

const (
	// ModeEmbedded runs storage in-process using a local backend.
	ModeEmbedded DatabaseMode = "embedded"

	// ModeRemote proxies operations to a remote qrdb server.
	ModeRemote DatabaseMode = "remote"
)

// validModes is the set of recognized database modes, used for O(1) lookup.
var validModes = map[DatabaseMode]struct{}{
	ModeEmbedded: {},
	ModeRemote:   {},
}

// Valid reports whether the database mode is recognized.
func (m DatabaseMode) Valid() bool {
	_, ok := validModes[m]
	return ok
}

// ---------------------------------------------------------------------------
// Raft cluster mode
// ---------------------------------------------------------------------------

// RaftClusterMode identifies the Raft consensus topology for a database.
type RaftClusterMode string

const (
	// RaftNone disables Raft consensus (standalone storage).
	RaftNone RaftClusterMode = "none"

	// RaftLocal runs a local development cluster with multiple in-process replicas.
	RaftLocal RaftClusterMode = "local"

	// RaftDistributed runs a production distributed cluster across network nodes.
	RaftDistributed RaftClusterMode = "distributed"
)

// validRaftClusterModes is the set of recognized Raft cluster modes.
var validRaftClusterModes = map[RaftClusterMode]struct{}{
	RaftNone:        {},
	RaftLocal:       {},
	RaftDistributed: {},
}

// Valid reports whether the Raft cluster mode is recognized.
func (r RaftClusterMode) Valid() bool {
	_, ok := validRaftClusterModes[r]
	return ok
}

// ---------------------------------------------------------------------------
// Discovery method
// ---------------------------------------------------------------------------

// DiscoveryMethod identifies how Raft peers are discovered during cluster formation.
type DiscoveryMethod string

const (
	// DiscoveryStatic uses a fixed peer list provided at configuration time.
	DiscoveryStatic DiscoveryMethod = "static"

	// DiscoveryMulticast uses UDP multicast with HMAC-SHA256 authentication.
	DiscoveryMulticast DiscoveryMethod = "multicast"

	// DiscoveryDNS uses DNS SRV record lookup for peer discovery.
	DiscoveryDNS DiscoveryMethod = "dns"

	// DiscoveryToken uses a token-based discovery service for dynamic peer exchange.
	DiscoveryToken DiscoveryMethod = "token"
)

// validDiscoveryMethods is the set of recognized discovery methods, used for O(1) lookup.
var validDiscoveryMethods = map[DiscoveryMethod]struct{}{
	DiscoveryStatic:    {},
	DiscoveryMulticast: {},
	DiscoveryDNS:       {},
	DiscoveryToken:     {},
}

// Valid reports whether the discovery method is recognized.
func (d DiscoveryMethod) Valid() bool {
	_, ok := validDiscoveryMethods[d]
	return ok
}

// ---------------------------------------------------------------------------
// Discovery configuration structs
// ---------------------------------------------------------------------------

// StaticDiscoveryConfig holds configuration for static peer discovery.
type StaticDiscoveryConfig struct {
	Peers        []string `yaml:"peers"        json:"peers"`
	SharedSecret string   `yaml:"sharedSecret" json:"sharedSecret,omitempty"`
}

// MulticastDiscoveryConfig holds configuration for UDP multicast peer discovery.
type MulticastDiscoveryConfig struct {
	SharedSecret     string `yaml:"sharedSecret"     json:"sharedSecret"`
	MulticastGroup   string `yaml:"multicastGroup"   json:"multicastGroup,omitempty"`
	Interface        string `yaml:"interface"         json:"interface,omitempty"`
	MinPeers         int    `yaml:"minPeers"          json:"minPeers,omitempty"`
	AnnounceInterval string `yaml:"announceInterval" json:"announceInterval,omitempty"`
	DiscoverTimeout  string `yaml:"discoverTimeout"  json:"discoverTimeout,omitempty"`
}

// Validate checks that the multicast discovery config has required fields.
func (m *MulticastDiscoveryConfig) Validate() error {
	if strings.TrimSpace(m.SharedSecret) == "" {
		return &DiscoverySharedSecretRequiredError{Method: string(DiscoveryMulticast)}
	}
	return nil
}

// DNSDiscoveryConfig holds configuration for DNS SRV record peer discovery.
type DNSDiscoveryConfig struct {
	Service       string `yaml:"service"       json:"service,omitempty"`
	Proto         string `yaml:"proto"         json:"proto,omitempty"`
	Domain        string `yaml:"domain"        json:"domain"`
	LookupTimeout string `yaml:"lookupTimeout" json:"lookupTimeout,omitempty"`
}

// Validate checks that the DNS discovery config has required fields.
func (d *DNSDiscoveryConfig) Validate() error {
	if strings.TrimSpace(d.Domain) == "" {
		return &DiscoveryDomainRequiredError{}
	}
	return nil
}

// TokenDiscoveryConfig holds configuration for token-based discovery.
type TokenDiscoveryConfig struct {
	Endpoint    string `yaml:"endpoint"    json:"endpoint"`
	Token       string `yaml:"token"       json:"token"`
	ClusterSize int    `yaml:"clusterSize" json:"clusterSize"`
	Timeout     string `yaml:"timeout"     json:"timeout,omitempty"`
}

// Validate checks that the token discovery config has required fields.
func (tc *TokenDiscoveryConfig) Validate() error {
	if strings.TrimSpace(tc.Endpoint) == "" {
		return &DiscoveryEndpointRequiredError{}
	}
	if strings.TrimSpace(tc.Token) == "" {
		return &DiscoveryTokenRequiredError{}
	}
	if tc.ClusterSize < 1 {
		return &DiscoveryClusterSizeError{Size: tc.ClusterSize}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Per-database configuration structs
// ---------------------------------------------------------------------------

// DatabaseRaftConfig holds Raft consensus settings for a single database.
type DatabaseRaftConfig struct {
	ClusterMode    RaftClusterMode           `yaml:"clusterMode"    json:"clusterMode"`
	ShardID        uint64                    `yaml:"shardId"        json:"shardId,omitempty"`
	ReplicaID      uint64                    `yaml:"replicaId"      json:"replicaId,omitempty"`
	RaftAddress    string                    `yaml:"raftAddress"    json:"raftAddress,omitempty"`
	Peers          []string                  `yaml:"peers"          json:"peers,omitempty"`
	LocalNodeCount int                       `yaml:"localNodeCount" json:"localNodeCount,omitempty"`
	Discovery      DiscoveryMethod           `yaml:"discovery"      json:"discovery,omitempty"`
	Static         *StaticDiscoveryConfig    `yaml:"static"         json:"static,omitempty"`
	Multicast      *MulticastDiscoveryConfig `yaml:"multicast"      json:"multicast,omitempty"`
	DNS            *DNSDiscoveryConfig       `yaml:"dns"            json:"dns,omitempty"`
	Token          *TokenDiscoveryConfig     `yaml:"token"          json:"token,omitempty"`
	// StateStorage is the storage of the database's Raft group state
	// (pebble, file or memory). Create records the value resolved from the
	// request or the node's database_defaults, so the database is opened
	// with it and never re-resolved against node config.
	StateStorage BackendType `yaml:"state_storage,omitempty" json:"state_storage,omitempty"`
}

// Validate checks that the Raft config is internally consistent.
func (r *DatabaseRaftConfig) Validate() error {
	if !r.ClusterMode.Valid() {
		return &InvalidRaftClusterModeError{Mode: string(r.ClusterMode)}
	}
	if r.StateStorage != "" {
		if _, ok := raftStateStorages[r.StateStorage]; !ok {
			return &InvalidRaftStateStorageError{StateStorage: r.StateStorage}
		}
	}

	// Discovery validation only applies to distributed mode.
	if r.ClusterMode != RaftDistributed {
		return nil
	}

	// Default to static discovery when not specified.
	if r.Discovery == "" {
		r.Discovery = DiscoveryStatic
	}

	if !r.Discovery.Valid() {
		return &InvalidDiscoveryMethodError{Method: string(r.Discovery)}
	}

	// Use map-based dispatch for discovery-specific validation.
	validators := map[DiscoveryMethod]func() error{
		DiscoveryStatic: func() error {
			// Static discovery uses the top-level Peers field or the Static config.
			return nil
		},
		DiscoveryMulticast: func() error {
			if r.Multicast == nil {
				return &DiscoveryConfigRequiredError{Method: string(DiscoveryMulticast)}
			}
			return r.Multicast.Validate()
		},
		DiscoveryDNS: func() error {
			if r.DNS == nil {
				return &DiscoveryConfigRequiredError{Method: string(DiscoveryDNS)}
			}
			return r.DNS.Validate()
		},
		DiscoveryToken: func() error {
			if r.Token == nil {
				return &DiscoveryConfigRequiredError{Method: string(DiscoveryToken)}
			}
			return r.Token.Validate()
		},
	}

	if validate, ok := validators[r.Discovery]; ok {
		return validate()
	}

	return nil
}

const (
	// BarrierModePassphrase selects a single-passphrase (software KDF)
	// sealing strategy for a per-database encryption barrier. It is the
	// default mode.
	BarrierModePassphrase = "passphrase"

	// BarrierModeShamir selects M-of-N Shamir quorum sealing for a
	// per-database encryption barrier, under its holders' authority.
	BarrierModeShamir = "shamir"
)

// DatabaseBarrierConfig holds encryption barrier settings for a single database.
type DatabaseBarrierConfig struct {
	Enabled        bool   `yaml:"enabled"        json:"enabled"`
	Mode           string `yaml:"mode"           json:"mode,omitempty"`           // "passphrase", "shamir", or a strategy a composer registered (WithBarrierStrategyRegistry)
	SharesRequired int    `yaml:"sharesRequired" json:"sharesRequired,omitempty"` // shamir threshold
	SharesTotal    int    `yaml:"sharesTotal"    json:"sharesTotal,omitempty"`    // shamir total shares
}

// MaxShamirShares is the most shares a database barrier's key can be split
// to: a share's x-coordinate is a non-zero byte of GF(2^8), so the seal
// splits a key to at most 255 shares.
const MaxShamirShares = 255

// DatabaseConnectionConfig holds connection settings for a remote database.
type DatabaseConnectionConfig struct {
	Transport string `yaml:"transport" json:"transport"` // "unix", "grpc", "rest", "quic"
	Address   string `yaml:"address"   json:"address"`
	CAFile    string `yaml:"caFile"    json:"caFile,omitempty"`
	CertFile  string `yaml:"certFile"  json:"certFile,omitempty"`
	KeyFile   string `yaml:"keyFile"   json:"keyFile,omitempty"`
}

// Validate checks that connection config has required fields.
func (c *DatabaseConnectionConfig) Validate() error {
	if strings.TrimSpace(c.Transport) == "" || strings.TrimSpace(c.Address) == "" {
		return &ConnectionRequiredError{}
	}
	return nil
}

// Validate checks a Shamir barrier's M-of-N against the bounds the seal
// splits a key under, 2 <= SharesRequired <= SharesTotal <= MaxShamirShares,
// so a scheme the seal cannot split is refused at create, before anything is
// persisted, rather than at initialization. It checks nothing for a barrier
// that is disabled or not Shamir.
func (b *DatabaseBarrierConfig) Validate() error {
	if b == nil || !b.Enabled || b.Mode != BarrierModeShamir {
		return nil
	}
	if b.SharesRequired < 2 || b.SharesRequired > b.SharesTotal || b.SharesTotal > MaxShamirShares {
		return &InvalidShamirSchemeError{SharesRequired: b.SharesRequired, SharesTotal: b.SharesTotal}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Status types
// ---------------------------------------------------------------------------

// StatusType represents the operational status of a database.
type StatusType string

const (
	// StatusOpen indicates the database is open and accepting operations.
	StatusOpen StatusType = "open"

	// StatusClosed indicates the database has been closed.
	StatusClosed StatusType = "closed"

	// StatusError indicates the database is in an error state.
	StatusError StatusType = "error"

	// StatusSealed indicates the database barrier is sealed and operations are blocked.
	StatusSealed StatusType = "sealed"

	// StatusDropping is the status a database REPORTS while Manager.Drop
	// fences it ahead of reclaiming its keyspace (see Database.Dropping):
	// Manager.Get refuses every caller with DroppingError whatever the
	// underlying status is (open or sealed). It is never stored as the
	// status itself -- the fence is a separate flag, which is what lets Drop
	// keep asking whether there is an open backend to release -- and it ends
	// when the drop completes (the catalog entry is removed) or a failed
	// drop rolls the fence back so the drop can be retried.
	StatusDropping StatusType = "dropping"

	// StatusRemote indicates the database is held by another node (see
	// DatabaseMeta.OwnerNode): this node opens no store for it and forwards its
	// requests to the owner. Only a listing reports it.
	StatusRemote StatusType = "remote"
)

// ---------------------------------------------------------------------------
// Protocol configuration
// ---------------------------------------------------------------------------

// ProtocolConfig controls which wire protocols are enabled for a database.
type ProtocolConfig struct {
	MySQL      bool        `yaml:"mysql"      json:"mysql"`
	PostgreSQL bool        `yaml:"postgresql" json:"postgresql"`
	Etcd       *EtcdConfig `yaml:"etcd"       json:"etcd,omitempty"`
}

// withSQLProtocols returns c with the MySQL and PostgreSQL settings of update
// and c's own etcd setting, which has its own update verb.
func (c ProtocolConfig) withSQLProtocols(update ProtocolConfig) ProtocolConfig {
	c.MySQL = update.MySQL
	c.PostgreSQL = update.PostgreSQL
	return c
}

// EtcdConfig holds per-database etcd wire protocol configuration.
type EtcdConfig struct {
	Enabled             bool     `yaml:"enabled"               json:"enabled"`
	ListenAddr          string   `yaml:"listen_addr"           json:"listen_addr"`
	AdvertiseClientURLs []string `yaml:"advertise_client_urls" json:"advertise_client_urls,omitempty"`
}

// Validate checks that the etcd config has required fields when enabled.
func (e *EtcdConfig) Validate() error {
	if !e.Enabled {
		return nil
	}
	if strings.TrimSpace(e.ListenAddr) == "" {
		return &EtcdListenAddrRequiredError{}
	}
	return nil
}

// ---------------------------------------------------------------------------
// SQL configuration
// ---------------------------------------------------------------------------

// Concurrency is a database's default SQL concurrency mode: whether DML in
// an SQL transaction takes row locks (pessimistic) or relies on the
// commit-time compare-and-swap alone (optimistic). SELECT ... FOR UPDATE and
// FOR SHARE take row locks in either mode. See docs/row-locking/.
type Concurrency string

const (
	// ConcurrencyOptimistic is the default: DML takes no locks, and a
	// conflicting commit fails with MySQL 1213.
	ConcurrencyOptimistic Concurrency = "optimistic"

	// ConcurrencyPessimistic makes DML take exclusive row locks, with current
	// reads, so concurrent writers of a row wait instead of failing at commit.
	ConcurrencyPessimistic Concurrency = "pessimistic"
)

// concurrencies is the set of accepted modes.
var concurrencies = map[Concurrency]bool{
	ConcurrencyOptimistic:  true,
	ConcurrencyPessimistic: true,
}

// SQLConfig holds a database's SQL settings.
type SQLConfig struct {
	// Concurrency is the database's default concurrency mode. Empty means
	// ConcurrencyOptimistic.
	Concurrency Concurrency `yaml:"concurrency" json:"concurrency,omitempty"`
}

// Validate refuses a concurrency mode that is neither empty nor one of the
// defined modes.
func (c *SQLConfig) Validate() error {
	if c.Concurrency == "" || concurrencies[c.Concurrency] {
		return nil
	}
	return &InvalidConcurrencyError{Concurrency: string(c.Concurrency)}
}

// EffectiveConcurrency returns the mode c selects: ConcurrencyOptimistic for
// a nil config or an empty mode.
func (c *SQLConfig) EffectiveConcurrency() Concurrency {
	if c == nil || c.Concurrency == "" {
		return ConcurrencyOptimistic
	}
	return c.Concurrency
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

// DatabaseConfig defines the configuration for creating or opening a database.
type DatabaseConfig struct {
	TenantID string         `yaml:"tenant_id,omitempty"     json:"tenant_id,omitempty"`
	Name     string         `yaml:"name"                    json:"name"`
	Backend  BackendType    `yaml:"backend"                 json:"backend"`
	Protocol ProtocolConfig `yaml:"protocol"                json:"protocol"`
	DataDir  string         `yaml:"data_dir,omitempty"      json:"data_dir,omitempty"`
	// DataDirDefault marks DataDir as the default the creating node resolved
	// under its own tenant root ({tenantRoot}/databases/{name}), not one an
	// operator named. That path names the creating node's disk: every other
	// node resolves the default under its own tenant root. Set only by the
	// server; never read from configuration or a request.
	DataDirDefault bool         `yaml:"-"                       json:"-"`
	Mode           DatabaseMode `yaml:"mode"                    json:"mode,omitempty"`
	StorageCodec   string       `yaml:"storage_codec,omitempty" json:"storage_codec,omitempty"`
	// Replicas is the requested replication factor for a dedicated-raft
	// (IsolationRaft) database: the number of voting replicas to place across
	// the cluster. It is meaningful only for raft-backed databases; for other
	// backends/engines it is ignored. Unset (0) defaults to 1 for raft. The
	// actual multi-node placement is performed by a later stage; this stage
	// carries, validates, and quota-meters the value.
	Replicas int `yaml:"replicas,omitempty"      json:"replicas,omitempty"`
	// DedicatedWAL opts a dedicated-raft (IsolationRaft) database into a
	// per-tenant-KEY WAL: its Raft log is written to a dedicated WAL store
	// barrier-encrypted under the owning tenant's barrier instead of the shared
	// system-barrier WAL (4d Option C). It is meaningful only for raft-backed
	// databases and is gated by the dedicated_wal entitlement plus the
	// MaxDedicatedWALGroups quota; when either refuses, the create fails with
	// that error rather than falling back to the shared WAL. For any other
	// backend the service clears the flag, so it is neither persisted nor
	// metered.
	DedicatedWAL bool                      `yaml:"dedicated_wal,omitempty" json:"dedicated_wal,omitempty"`
	Raft         *DatabaseRaftConfig       `yaml:"raft"                    json:"raft,omitempty"`
	Barrier      *DatabaseBarrierConfig    `yaml:"barrier"                 json:"barrier,omitempty"`
	Connection   *DatabaseConnectionConfig `yaml:"connection"              json:"connection,omitempty"`
	SQL          *SQLConfig                `yaml:"sql"                     json:"sql,omitempty"`
	// Objstore configures a database whose backend is objstore: the
	// go-objstore provider, its settings and the credential handle. It is
	// ignored for every other backend.
	Objstore *DatabaseObjstoreConfig `yaml:"objstore,omitempty" json:"objstore,omitempty"`

	// Incarnation is the database incarnation (Database.Incarnation) an
	// object-storage backend opens its provider namespace as: the owner
	// marker names it, so a release by a dropped incarnation never reclaims
	// a successor of the same tenant and name. The Manager sets it before
	// every open from the catalog record, the new incarnation or the release
	// ledger entry; it is never configured or persisted.
	Incarnation string `yaml:"-" json:"-"`
}

// DatabaseObjstoreConfig is a per-database objstore backend. Settings carry
// no inline credential (objstore.New refuses one); the key and secret are
// named by file and opened through the credential handle
// (objstore.WithCredentialFiles), so the engine never holds a plaintext copy.
type DatabaseObjstoreConfig struct {
	// Provider is the go-objstore provider: "local", "memory", "s3", "gcs"
	// or "azure", or one registered with objstore.RegisterProvider.
	Provider string `yaml:"provider" json:"provider"`
	// Settings are the provider's non-secret settings (bucket, region,
	// endpoint, path, ...).
	Settings map[string]string `yaml:"settings,omitempty" json:"settings,omitempty"`
	// KeyFile and SecretFile name the access key and secret the provider
	// authenticates with; both empty means the provider's own default chain.
	KeyFile    string `yaml:"key_file,omitempty"    json:"key_file,omitempty"`
	SecretFile string `yaml:"secret_file,omitempty" json:"secret_file,omitempty"`
}

// Clone returns a deep copy (nil for nil): a database keeps its own provider
// block, so a caller that reuses or mutates its config cannot redirect the
// namespace a live database reclaims and releases.
func (c *DatabaseObjstoreConfig) Clone() *DatabaseObjstoreConfig {
	if c == nil {
		return nil
	}
	out := *c
	out.Settings = maps.Clone(c.Settings)
	return &out
}

// Directory names a volume-isolated tenant's own Raft host keeps under
// {DataRoot}/databases, beside that tenant's per-database directories
// ({DataRoot}/databases/<name>). They are the single source for both the host
// layout and the names a database may not take.
const (
	// TenantHostWALDirName is the tenant host's WAL directory.
	TenantHostWALDirName = "wal"
	// TenantHostNodeHostDirName is the tenant host's node-host directory.
	TenantHostNodeHostDirName = "nodehost"
	// TenantHomeName names an isolated tenant's home group: the Raft group of
	// the tenant's own that holds its identity records and DEK keyring. It is
	// both the group's placement name and its directory beside the tenant's
	// databases. It is never a catalog database. It is tenant.HomeName, the
	// keyspace a standalone node's home store occupies in the tenant barrier,
	// so reserving the one reserves the other.
	TenantHomeName = tenant.HomeName

	// TenantHomeID is the placement id of an isolated tenant's home group.
	// Every other database is placed under the opaque id its catalog record
	// carries, but the home group has no catalog record: the tenant's catalog
	// lives in the home store, reached through this placement. Its id is the
	// reserved home name, which names nothing the tenant chose, and no
	// allocated id (32 hex digits) can equal it.
	TenantHomeID = TenantHomeName
)

// reservedNames is the set of database names that collide with a directory
// or group the node keeps beside per-database directories, lower-cased so the
// check also holds on a case-insensitive filesystem.
var reservedNames = map[string]struct{}{
	TenantHostWALDirName:      {},
	TenantHostNodeHostDirName: {},
	TenantHomeName:            {},
}

// IsReservedName reports whether name is reserved for node state and may not
// name a database.
func IsReservedName(name string) bool {
	_, reserved := reservedNames[strings.ToLower(name)]
	return reserved
}

// IsTenantHome reports whether name selects TenantHomeName, an isolated
// tenant's home group. The group holds the tenant's identity records and DEK
// keyring and is read only through the tenant's home store; a resolver that
// takes a database name from a caller refuses it exactly as it refuses a
// database that does not exist, because the group's placement makes the name
// resolvable even though no catalog database carries it.
func IsTenantHome(name string) bool {
	return strings.EqualFold(name, TenantHomeName)
}

// Validate checks that the configuration is complete and consistent.
// It returns a typed error when any field is missing or invalid.
//
// Empty Mode defaults to ModeEmbedded for backward compatibility.
// Remote mode requires a non-nil Connection config.
// Embedded mode requires a valid Backend.
func (c *DatabaseConfig) Validate() error {
	if c.Name == "" || !namePattern.MatchString(c.Name) {
		return &InvalidNameError{Name: c.Name}
	}
	if IsReservedName(c.Name) {
		return &ReservedNameError{Name: c.Name}
	}

	// Default empty mode to embedded for backward compatibility.
	if c.Mode == "" {
		c.Mode = ModeEmbedded
	}
	if !c.Mode.Valid() {
		return &InvalidModeError{Mode: string(c.Mode)}
	}

	if c.Mode == ModeRemote {
		if c.Connection == nil {
			return &ConnectionRequiredError{}
		}
		if err := c.Connection.Validate(); err != nil {
			return err
		}
	} else if !c.Backend.Valid() {
		// Embedded mode requires a valid backend.
		return &InvalidBackendError{Backend: string(c.Backend)}
	}

	if c.Raft != nil {
		if err := c.Raft.Validate(); err != nil {
			return err
		}
	}

	if c.Protocol.Etcd != nil {
		if err := c.Protocol.Etcd.Validate(); err != nil {
			return err
		}
	}

	if c.SQL != nil {
		if err := c.SQL.Validate(); err != nil {
			return err
		}
	}

	if err := c.Barrier.Validate(); err != nil {
		return err
	}

	// Validate per-database storage codec when specified.
	if c.StorageCodec != "" {
		found := false
		for _, ct := range dao.DocumentCodecs() {
			if string(ct) == c.StorageCodec {
				found = true
				break
			}
		}
		if !found {
			return &InvalidStorageCodecError{Codec: c.StorageCodec}
		}
	}

	return nil
}

// HasDedicatedStore reports whether this database's storage is physically
// dedicated to it, as opposed to sharing the system's default store keyspace
// with every other prefix-isolated database on the node. A database gets a
// dedicated store when it is routed to its own directory -- an
// IsolationVolume tenant's DataRoot, an IsolationRaft tenant's dedicated
// shard directory, or an explicit operator-supplied DataDir -- or when it is
// backed by a dedicated Raft group (BackendRaft). A database left at the
// package-computed default path ({dataDir}/databases/{name}/data) shares the
// same physical store class as every other database created the same way and
// is not dedicated.
//
// Only a database with a dedicated store can host a cryptographically
// meaningful per-database encryption barrier: EnsureBarrier rejects enabling
// one on a non-dedicated database with SharedStoreBarrierUnsupportedError,
// since a barrier layered over shared storage would be inert state with no
// real isolation effect (the shared store's own at-rest encryption already
// governs the underlying bytes).
func (c *DatabaseConfig) HasDedicatedStore() bool {
	return c.Backend == BackendRaft || strings.TrimSpace(c.DataDir) != ""
}

// BarrierOnDataPath reports whether a per-database barrier on this database
// would wrap the store its data is served from. That holds only for a
// non-raft database with a store of its own (an explicit DataDir): the
// Manager wraps that store in a BarrierBackend and the request resolver
// serves the database from it. A backend: raft database has a dedicated
// store too (HasDedicatedStore), but its data is served from its Raft group,
// never from the Backend the Manager opens for it, so a barrier there would
// wrap an unused placeholder.
//
// The configuration alone cannot see the owning tenant's isolation mode. A
// volume- or raft-isolated tenant serves every database from the tenant's
// own store, so the service layer refuses a barrier for those tenants on top
// of this check; see BarrierOffDataPathError.
func (c *DatabaseConfig) BarrierOnDataPath() bool {
	return c.Backend != BackendRaft && strings.TrimSpace(c.DataDir) != ""
}

// ---------------------------------------------------------------------------
// Metadata
// ---------------------------------------------------------------------------

// DatabaseMeta is a database's record in the Catalog.
type DatabaseMeta struct {
	TenantID string         `json:"tenant_id,omitempty"`
	Name     string         `json:"name"`
	Backend  BackendType    `json:"backend"`
	Protocol ProtocolConfig `json:"protocol,omitempty"`
	DataDir  string         `json:"data_dir,omitempty"`
	// DataDirDefault records that DataDir is the default the creating node
	// resolved under its tenant root, not an operator-set data_dir
	// (DatabaseConfig.DataDirDefault). The catalog stores it beside the
	// record, never in it (recordExtension).
	DataDirDefault bool                      `json:"data_dir_default,omitempty"`
	Mode           DatabaseMode              `json:"mode,omitempty"`
	StorageCodec   string                    `json:"storage_codec,omitempty"`
	Replicas       int                       `json:"replicas,omitempty"`
	DedicatedWAL   bool                      `json:"dedicated_wal,omitempty"`
	Raft           *DatabaseRaftConfig       `json:"raft,omitempty"`
	Barrier        *DatabaseBarrierConfig    `json:"barrier,omitempty"`
	Connection     *DatabaseConnectionConfig `json:"connection,omitempty"`
	SQL            *SQLConfig                `json:"sql,omitempty"`

	// Dropping is true from the moment Manager.Drop fences this database
	// (step 0, before it reclaims the keyspace) until the drop finishes and
	// removes this record entirely. A node that restarts while it is true
	// reopens the database fenced (it reports StatusDropping; its stored
	// status is StatusOpen), so a crash mid-drop does not silently drop the
	// fence and let a write land in a keyspace whose reclamation was
	// interrupted (go-qrdb#482). A failed drop that rolls its store fence
	// back clears it again, which is what makes the drop retryable rather
	// than stuck.
	Dropping bool `json:"dropping,omitempty"`

	// DropClaim identifies the drop that set Dropping: a random value each
	// Manager.Drop call writes with the fence, in one compare-and-swap, so
	// the record names one drop however many nodes attempt one. Only that
	// drop removes the record or rolls the fence back; a drop whose claim
	// was taken over -- a retry, on any node, of a drop that crashed or
	// stalled -- leaves both to the drop that holds it. Empty while
	// Dropping is false.
	DropClaim string `json:"drop_claim,omitempty"`

	// Provisional is true for an API-created record from the moment
	// Manager.create writes it until the caller's create guard accepts the
	// database. A provisioned (shared) database created at node boot is
	// written serving (Provisional false): there is no API create to guard,
	// and a peer provisioning the same name, or this node's next run, must
	// find it serving. A provisional
	// record serves nothing: no node opens it (Manager.Open, GetOwned,
	// OpenAll) and RecordedIdentity does not resolve it, so no request can
	// write to a database the guard may still refuse. A refused create
	// whose cleanup could not remove the record leaves it provisional, as
	// does a crash between the write and the acceptance. A drop of the name
	// reclaims such a stranded record (Manager.reclaimProvisional): it
	// claims the record by incarnation with a fresh DropClaim and deletes it
	// conditional on both, never serving it; a create never promotes a
	// record a reclaim has claimed.
	Provisional bool `json:"provisional,omitempty"`

	// ID is the database's opaque, never-reused id (NewDatabaseID),
	// allocated when the database is created and fixed for its life. The
	// catalog record is the one place that maps the name to it: every
	// record outside the tenant's catalog -- the placement table in the
	// system store above all -- names the database by this id, never by
	// its name.
	//
	// A database every node provisions at boot (Manager.Provision) is the
	// exception: its id is its name, the same on every node and after a drop,
	// and the stored record leaves it out. Such a database is never a raft
	// one with a shard of its own, so it has no placement entry and no drop
	// record that a reused id could confuse. The catalog stores any other id
	// beside the record, never in it, since an older binary refuses a field it
	// does not know (recordExtension).
	ID string `json:"id,omitempty"`

	// Incarnation is the database's incarnation (see
	// Database.Incarnation). Absent in metadata written before incarnations
	// existed, which reopens the database with an empty one.
	Incarnation string `json:"incarnation,omitempty"`

	// Generation is the number the catalog gave this create of the
	// tenant's name: one higher than any earlier create of the name, kept
	// by a per-name counter that a drop leaves (KVCatalog.Create). Zero in
	// a record written before generations existed. Generations are
	// monotonic, not dense. The catalog stores it beside the record, never
	// in it, since an older binary refuses a field it does not know
	// (recordExtension).
	Generation uint64 `json:"generation,omitempty"`

	// OwnerNode is the node that holds a database whose backend is not raft:
	// the identity (Manager.SetLocalNode) of the node that created it. Only
	// that node opens the database's store; every other node forwards the
	// database's requests to it (OD-2). Empty for a raft database, whose
	// placement names its replicas, for a provisioned database, which every
	// node holds for itself, and for a database created where no node
	// identity is set (a standalone node); such a record opens on any node.
	OwnerNode string `json:"owner_node,omitempty"`

	// Objstore is a `backend: objstore` database's provider, settings and
	// credential file paths (DatabaseConfig.Objstore), so a reopen -- after a
	// restart, on the owner node -- opens the same provider. It carries the
	// paths of the credential files, never their contents.
	Objstore *DatabaseObjstoreConfig `json:"objstore,omitempty"`
}

// ---------------------------------------------------------------------------
// Runtime info
// ---------------------------------------------------------------------------

// DatabaseInfo provides runtime information about a database instance.
type DatabaseInfo struct {
	TenantID string `json:"tenant_id,omitempty"`
	Name     string `json:"name"`
	// ID is the database's opaque id (DatabaseMeta.ID): the key of its
	// placement entry. It is internal routing state, never sent to a client.
	ID           string                    `json:"-"`
	Backend      BackendType               `json:"backend"`
	Status       StatusType                `json:"status"`
	Protocol     ProtocolConfig            `json:"protocol,omitempty"`
	DataDir      string                    `json:"data_dir,omitempty"`
	ShardID      uint64                    `json:"shard_id,omitempty"` // only raft mode
	Mode         DatabaseMode              `json:"mode,omitempty"`
	StorageCodec string                    `json:"storage_codec,omitempty"`
	Replicas     int                       `json:"replicas,omitempty"`      // only raft mode
	DedicatedWAL bool                      `json:"dedicated_wal,omitempty"` // only raft mode
	Raft         *DatabaseRaftConfig       `json:"raft,omitempty"`
	Barrier      *DatabaseBarrierConfig    `json:"barrier,omitempty"`
	Connection   *DatabaseConnectionConfig `json:"connection,omitempty"`
	SQL          *SQLConfig                `json:"sql,omitempty"`
	Compaction   *compaction.Policy        `json:"compaction,omitempty"`
	// CompactionUnavailable reports that the database's store could not be
	// read for its scheduled-compaction policy, so Compaction is unknown --
	// not off. The rest of the information stands.
	CompactionUnavailable bool `json:"compaction_unavailable,omitempty"`
	// OwnerNode is the node that holds the database (DatabaseMeta.OwnerNode); empty
	// when any node opens it.
	OwnerNode string `json:"owner_node,omitempty"`
	// Binding is the read-only block reporting what ResolveBinding decided
	// for the database: where its writes are applied and whose key encrypts
	// its store. It is absent where the node has no binding factory that
	// describes bindings (raft mode until raft bindings).
	Binding *DatabaseBinding `json:"binding,omitempty"`
}

// DatabaseBinding is the read-only binding block of DatabaseInfo.
type DatabaseBinding struct {
	// Kind is the kind of host that applies the database's writes.
	Kind BindingKind `json:"kind"`
	// Nodes are the nodes that hold the database: the owner node when one
	// is recorded, none when any node opens it.
	Nodes []string `json:"nodes,omitempty"`
	// Encryption names whose key encrypts the store at rest: "node",
	// "tenant", or "tenant+database" when the database has its own barrier
	// over the tenant's.
	Encryption string `json:"encryption"`
	// Generation numbers the create of this database's name: every create
	// of the tenant's name records one higher than any earlier create of
	// it, so a name dropped and created again reports a higher generation
	// (DatabaseMeta.Generation).
	Generation uint64 `json:"generation"`
}
