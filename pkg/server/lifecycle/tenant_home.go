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

package lifecycle

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const (
	// defaultHomeReadyTimeout bounds how long EnsureHome waits for a new
	// home group to elect a leader and serve a read.
	defaultHomeReadyTimeout = 30 * time.Second
	// defaultHomeReadyInterval is the pause between EnsureHome's readiness
	// probes.
	defaultHomeReadyInterval = 100 * time.Millisecond
	// defaultHomeVotersTimeout bounds how long EnsureHome waits for a home
	// group that serves to have the voters it is to have. A node that is
	// down or closed to the tenant holds a create up no longer than this.
	defaultHomeVotersTimeout = 10 * time.Second
	// homeReadyProbeKey is the key EnsureHome reads to learn the home group
	// serves linearizable reads. It is never written.
	homeReadyProbeKey = "__home/ready"
)

// TenantHomeServices resolves the services of a tenant's dedicated Raft
// group, starting the local replica when this node holds one.
// *server.RaftBackendFactory implements it.
type TenantHomeServices interface {
	Services(ctx context.Context, tenantID, db string) (*server.DatabaseServices, error)

	// IsShardJoining reports whether this node's replica of shardID is still
	// in its join window: added after the group formed and not yet caught up.
	IsShardJoining(shardID uint64) bool
}

// TenantHomeCatchingUpError is returned by HomeStore while this node's replica
// of a tenant's home group is catching up. A node is not in the home group's
// serving set until its replica has caught up: the request is refused here as
// a retryable unavailable and served by a node that is, never from a stale
// replica and never by proxying the tenant's records through this node.
type TenantHomeCatchingUpError struct {
	TenantID string
}

// Error implements error.
func (e *TenantHomeCatchingUpError) Error() string {
	return "lifecycle: tenant " + e.TenantID + " home replica on this node is catching up"
}

// TenantHomeProvisioner places a tenant's home group. *service.DatabaseService
// implements it.
type TenantHomeProvisioner interface {
	ProvisionTenantHome(ctx context.Context, tenantID string) (*placement.Placement, error)
}

// TenantHomeNotReadyError is returned by EnsureHome when a home group was
// placed and started but did not serve a read within the readiness bound.
type TenantHomeNotReadyError struct {
	TenantID string
	Err      error
}

// Error implements error.
func (e *TenantHomeNotReadyError) Error() string {
	msg := "lifecycle: tenant " + e.TenantID + " home group not ready"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the last readiness probe's error.
func (e *TenantHomeNotReadyError) Unwrap() error { return e.Err }

// TenantHomes is the raft-mode tenant.HomeStoreSource over isolated tenants'
// home groups: a dedicated Raft group per tenant, named
// database.TenantHomeName, replicated on every node, with its log and
// snapshots under the tenant's key. Every node resolves the home store from
// its own replica once that replica has caught up, which is what lets any
// node authenticate an isolated tenant's callers.
type TenantHomes struct {
	services    TenantHomeServices
	provisioner TenantHomeProvisioner

	readyTimeout  time.Duration
	readyInterval time.Duration
	votersTimeout time.Duration

	// stores caches the adapter built over each tenant's current services
	// bundle, keyed by tenant ID; see HomeStore.
	stores sync.Map // map[string]*homeStoreEntry
}

// homeStoreEntry is one cached home store and the services bundle it was
// built over.
type homeStoreEntry struct {
	services *server.DatabaseServices
	store    kvstore.KVStore
}

// Compile-time interface check.
var _ tenant.HomeStoreSource = (*TenantHomes)(nil)

// NewTenantHomes returns the home-store source over services and provisioner.
func NewTenantHomes(services TenantHomeServices, provisioner TenantHomeProvisioner) *TenantHomes {
	return &TenantHomes{
		services:      services,
		provisioner:   provisioner,
		readyTimeout:  defaultHomeReadyTimeout,
		readyInterval: defaultHomeReadyInterval,
		votersTimeout: defaultHomeVotersTimeout,
	}
}

// AttachTenantHomes attaches isolated tenants' home groups to n's store
// resolver, over the dedicated-raft services: the raft-mode home source. See
// attachHomeSource for the served resolvers. It reports false, attaching
// nothing, when n has no routing resolver or its database service cannot
// place a home group; isolated tenants then fail closed rather than resolving
// to the system shard.
func AttachTenantHomes(n *Node, services TenantHomeServices, served ...tenant.StoreResolver) bool {
	if services == nil {
		return false
	}
	provisioner, ok := n.Database.(TenantHomeProvisioner)
	if !ok {
		return false
	}
	if !attachHomeSource(n, NewTenantHomes(services, provisioner), served) {
		return false
	}
	// A barrier tenant's and a barrier database's verifiable logs are
	// applied in the same barrier-sealed groups.
	n.logGroups.attach(services)
	// The home group's leader is the one node that completes a tenant's
	// pending first admin.
	if leader, ok := services.(databaseLeader); ok {
		n.homeLeader.Store(&databaseLeadership{leader})
	}
	// A node that becomes that leader completes an admin left pending by an
	// init or unseal another node served. The event arrives on the Raft
	// host's event dispatcher, which must not wait out a completion's retry
	// budget, so the completion runs as the node's own work and stops with
	// the node.
	if events, ok := services.(homeLeaderEvents); ok {
		if notifier, ok := n.Tenant.(homeLeadershipNotifier); ok {
			events.OnHomeLeaderReady(func(tenantID string) {
				n.work.start(func(ctx context.Context) {
					notifier.HomeLeadershipGained(ctx, tenantID)
				})
			})
		}
	}
	return true
}

// AttachLocalTenantHomes attaches the standalone home source to n's store
// resolver: each isolated tenant's home store is its own barrier's backend
// at its data root (tenant.LocalHomes). It is for a standalone node only; a
// clustered node attaches its home groups with AttachTenantHomes, since a
// node-local store would hold the records on one node alone. It reports
// false, attaching nothing, when n has no routing resolver or registry is
// nil.
//
// gate admits every home-store operation (tenant.WithHomeAdmission): it is
// the node's tenant-host registry, whose encryption migration fences and
// drains the home store it re-encrypts. A nil gate admits every operation,
// for a node that runs no migration. Each home opens with the node's
// storage section (cache size, open files, the objstore provider), which the
// daemon and the embedded node record on n before attaching
// (internal/homestorage); a node without one opens its homes with the
// default section.
func AttachLocalTenantHomes(n *Node, registry *seal.BarrierRegistry, gate tenant.HomeAdmission, served ...tenant.StoreResolver) bool {
	if n == nil || registry == nil {
		return false
	}
	backendType := n.homeBackend
	if backendType == "" {
		backendType = database.BackendPebble
	}
	if n.homeDataDir == "" && backendType != database.BackendMemory {
		return false
	}
	opener, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:    backendType,
		DataDir:    n.homeDataDir,
		Storage:    n.homeStorage,
		MaxIndexes: n.homeMaxIndexes,
		Registry:   registry,
	})
	if err != nil {
		return false
	}
	opts := []tenant.LocalHomesOption{tenant.WithHomeIndexCheck(opener.checkHomeIndexes)}
	if gate != nil {
		opts = append(opts, tenant.WithHomeAdmission(gate))
	}
	homes, err := tenant.NewLocalHomes(registry, generationalHomes{opener}, opts...)
	if err != nil {
		return false
	}
	if !attachHomeSource(n, homes, served) {
		return false
	}
	n.addCloser(opener.Close)
	n.localHomes = opener
	homecoord.SetHomeServices(registry, &homeServiceSource{homes: opener, registry: registry, gate: gate})
	registry.OnTenantUnsealed(opener.openOnUnseal)
	// A tenant the boot restore unsealed before this observer was set gets
	// its home, and so its lease sweeper, now.
	for _, id := range registry.ListTenants() {
		if tb, gerr := registry.GetTenant(id); gerr == nil && !tb.IsSealed() {
			opener.openOnUnseal(context.Background(), id)
		}
	}
	// An encryption migration holds a tenant's home closed while it
	// re-encrypts the home's files.
	if c, ok := gate.(localHomeHolderSetter); ok {
		c.SetLocalHomeHolder(opener)
	}
	// DELETE TENANT reclaims the standalone home -- its local directory and,
	// on an objstore node, its bucket prefix -- before the database
	// service retires any home-group placement.
	if w, ok := n.Tenant.(tenant.TeardownWiring); ok {
		var next tenant.HomeRetirer
		if r, ok := n.Database.(tenant.HomeRetirer); ok {
			next = r
		}
		w.SetHomeRetirer(localHomeRetirer{homes: opener, next: next})
	}
	// The same barriers serve each isolated tenant's verifiable logs, in
	// their own keyspace (service.BarrierLogKeyspace).
	n.logGroups.attachLocal(registry, gate)
	return true
}

// localHomeHolderSetter is the gate of AttachLocalTenantHomes that also
// runs an encryption migration (server.TenantHostRegistry): it is told how
// to hold a tenant's home closed.
type localHomeHolderSetter interface {
	SetLocalHomeHolder(h server.LocalHomeHolder)
}

func init() {
	homestorage.Register(func(node any, storage qrdbconfig.StorageConfig) bool {
		n, ok := node.(*Node)
		if !ok || n == nil {
			return false
		}
		n.homeStorage = storage
		return true
	})
}

// Compile-time interface checks.
var (
	_ localHomeHolderSetter  = (*server.TenantHostRegistry)(nil)
	_ server.LocalHomeHolder = (*LocalTenantHomes)(nil)
)

// attachHomeSource attaches source to n's store resolver and to every served
// resolver -- one a composer built beside n's to back the services it serves
// (the daemon's authentication path). Every resolver that can route an
// isolated tenant must reach the same home store: one left without it fails
// the tenant closed, so its callers could not sign in on a node that had just
// written their records. It reports false, attaching nothing, when n's
// resolver cannot route to a home store.
func attachHomeSource(n *Node, source tenant.HomeStoreSource, served []tenant.StoreResolver) bool {
	router, ok := n.StoreResolver.(tenant.HomeRouter)
	if !ok {
		return false
	}
	router.SetHomeStoreSource(source)
	for _, r := range served {
		if other, ok := r.(tenant.HomeRouter); ok {
			other.SetHomeStoreSource(source)
		}
	}
	// A tenant caller's named credentials live in its home store too, so a
	// rotation policy or claim is one record for every node.
	if creds, ok := n.Credential.(tenantHomesSetter); ok {
		creds.SetTenantHomes(source)
	}
	n.homeSource.Store(&attachedHomeSource{source: source})
	return true
}

// attachedHomeSource boxes the attached tenant.HomeStoreSource for
// Node.homeSource.
type attachedHomeSource struct {
	source tenant.HomeStoreSource
}

// TenantHomes returns the tenant home source attached to n --
// tenant.LocalHomes on a standalone node (AttachLocalTenantHomes), the
// Raft-backed TenantHomes on a clustered one (AttachTenantHomes) -- or nil
// when none is attached (no barrier registry, tenant homes not wired).
func (n *Node) TenantHomes() tenant.HomeStoreSource {
	if n == nil {
		return nil
	}
	if h := n.homeSource.Load(); h != nil {
		return h.source
	}
	return nil
}

// tenantHomesSetter is the credential service's attach point for the tenant
// home stores (service.CredentialService.SetTenantHomes).
type tenantHomesSetter interface {
	SetTenantHomes(src tenant.HomeStoreSource)
}

// HomeStore implements tenant.HomeStoreSource. It fails, and the resolver
// fails closed, where the tenant's barrier is sealed, this node holds no
// replica of the home group, or its replica is still catching up
// (TenantHomeCatchingUpError).
//
// The services bundle is cached by the factory and replaced when the shard is
// retired (a barrier recycle, a restore), so the adapter is rebuilt whenever
// the bundle it was built over is no longer the current one.
func (h *TenantHomes) HomeStore(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	svcs, err := h.services.Services(ctx, tenantID, database.TenantHomeName)
	if err != nil {
		return nil, err
	}
	if h.services.IsShardJoining(svcs.ShardID) {
		return nil, &TenantHomeCatchingUpError{TenantID: tenantID}
	}
	if cached, ok := h.stores.Load(tenantID); ok {
		if entry, ok := cached.(*homeStoreEntry); ok && entry.services == svcs {
			return entry.store, nil
		}
	}
	store, err := NewGuardedKVStoreAdapter(svcs.KV, svcs.Index, svcs.Transaction)
	if err != nil {
		return nil, err
	}
	h.stores.Store(tenantID, &homeStoreEntry{services: svcs, store: store})
	return store, nil
}

// EnsureHome implements tenant.HomeStoreSource. It places the home group
// and, where the tenant's barrier is unsealed on this node, starts the local
// replica and waits until it has caught up and the group serves a read. A
// sealed barrier is not a failure: the replicas start when the tenant is
// unsealed.
//
// One node founds the group and the others join it, so a group that serves may
// still be unable to lose a node. EnsureHome waits for its voters too
// (awaitHomeVoters).
func (h *TenantHomes) EnsureHome(ctx context.Context, tenantID string) error {
	p, err := h.provisioner.ProvisionTenantHome(ctx, tenantID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, h.readyTimeout)
	defer cancel()
	ticker := time.NewTicker(h.readyInterval)
	defer ticker.Stop()
	for {
		store, err := h.HomeStore(ctx, tenantID)
		if errors.Is(err, seal.ErrSealed) {
			return nil
		}
		// A replica another node's group is still adding catches up in a
		// moment, and a start whose request of the placement table timed
		// out goes on from where it stopped; any other failure to resolve
		// the store is final.
		var catchingUp *TenantHomeCatchingUpError
		if err != nil && !errors.As(err, &catchingUp) && !service.LeadershipTransient(err) {
			return err
		}
		if err == nil {
			if _, err = store.Get(ctx, homeReadyProbeKey); err == nil {
				h.awaitHomeVoters(ctx, p)
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return &TenantHomeNotReadyError{TenantID: tenantID, Err: err}
		case <-ticker.C:
		}
	}
}

// awaitHomeVoters returns once placement records as many voters as p's group is
// to have, and after votersTimeout at the latest. A group that is short of
// voters by then serves, and gains them when their nodes are up and open to the
// tenant: that is no failure of the create.
func (h *TenantHomes) awaitHomeVoters(ctx context.Context, p *placement.Placement) {
	ctx, cancel := context.WithTimeout(ctx, h.votersTimeout)
	defer cancel()
	ticker := time.NewTicker(h.readyInterval)
	defer ticker.Stop()
	for !homeHasItsVoters(p) {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// An existing placement is returned unchanged; a read that fails is
		// made again.
		if now, err := h.provisioner.ProvisionTenantHome(ctx, p.TenantID); err == nil {
			p = now
		}
	}
}

// homeHasItsVoters reports whether p records the voters its group is to have.
func homeHasItsVoters(p *placement.Placement) bool {
	voters := 0
	for _, r := range p.Replicas {
		if r.State == placement.ReplicaStateActive {
			voters++
		}
	}
	return voters >= p.RF
}
