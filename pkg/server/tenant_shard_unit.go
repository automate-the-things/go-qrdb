package server

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ErrTenantShardRestoreUnsupported reports a tenant host whose snapshot
// provider cannot import a shard online.
var ErrTenantShardRestoreUnsupported = errors.New("tenant host shard cannot be restored online")

// TenantShardUnit is a standalone backup unit backed by an isolated
// tenant's own Host: its export is the tenant host shard's snapshot stream
// and its import stops the shard, loads the stream and starts the shard
// again with the inputs the Host was built with.
type TenantShardUnit struct {
	reg      *TenantHostRegistry
	tenantID string
}

var _ service.StandaloneShardUnit = (*TenantShardUnit)(nil)

// NewTenantShardUnit returns the shard unit of tenantID's Host in reg. The
// Host is resolved (and built when not yet started) through reg on each
// call.
func NewTenantShardUnit(reg *TenantHostRegistry, tenantID string) *TenantShardUnit {
	return &TenantShardUnit{reg: reg, tenantID: tenantID}
}

// ExportSnapshot returns the tenant host shard's snapshot stream.
func (u *TenantShardUnit) ExportSnapshot(ctx context.Context) ([]byte, error) {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return nil, err
	}
	return service.NewHostShardSnapshotProvider(th.adapter).SnapshotShard(ctx, tenantHostShardID)
}

// ImportSnapshot loads data into the tenant host shard: stop, import,
// restart. A failed import restarts the shard on its prior state.
func (u *TenantShardUnit) ImportSnapshot(ctx context.Context, data []byte) error {
	th, err := u.reg.host(ctx, u.tenantID)
	if err != nil {
		return err
	}
	p := service.NewHostShardSnapshotProvider(th.adapter, service.WithTenantHost(), service.WithShardRestarter(tenantShardRestarter{th: th}))
	online, ok := p.(service.OnlineShardRestorer)
	if !ok {
		return &TenantHostError{TenantID: u.tenantID, Op: "restore", Err: ErrTenantShardRestoreUnsupported}
	}
	return online.RestoreShardOnline(ctx, tenantHostShardID, data)
}

// host resolves tenantID's started Host, building it when needed.
func (r *TenantHostRegistry) host(ctx context.Context, tenantID string) (*tenantHost, error) {
	if _, err := r.Services(ctx, tenantID); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	th, ok := r.hosts[tenantID]
	if !ok {
		return nil, &TenantHostError{TenantID: tenantID, Op: "resolve", Err: ErrTenantHostUnavailable}
	}
	return th, nil
}

// tenantShardRestarter stops and restarts a tenant host's shard around a
// snapshot import, with the members, state machine and shard config the
// Host was started with.
type tenantShardRestarter struct {
	th *tenantHost
}

func (r tenantShardRestarter) StopForRestore(shardID uint64) error {
	return r.th.host.StopShard(shardID)
}

func (r tenantShardRestarter) RestartAfterRestore(ctx context.Context, shardID uint64) error {
	if err := r.th.host.StartShard(r.th.members, false, r.th.createFn, r.th.shardCfg); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "start-shard", Err: err}
	}
	if err := WaitForShardServing(ctx, r.th.host, shardID); err != nil {
		return &TenantHostError{TenantID: r.th.tenantID, Op: "await-leader", Err: err}
	}
	return nil
}

// TenantShardSources returns the shard unit sources of an isolated tenant
// set: one per tenant in existing, and, for each tenant unit in create whose
// tenant is not in existing, the tenant newTenant creates for the restore.
// A created tenant's source is marked Created, which makes it the only kind
// of shard unit a restore may import into (service.StandaloneUnitSource).
func TenantShardSources(ctx context.Context, reg *TenantHostRegistry, existing []string, create []service.BackupUnit, newTenant func(ctx context.Context, tenantID string) error) ([]service.StandaloneUnitSource, error) {
	have := make(map[string]bool, len(existing))
	out := make([]service.StandaloneUnitSource, 0, len(existing)+len(create))
	for _, id := range existing {
		if have[id] {
			continue
		}
		have[id] = true
		out = append(out, service.StandaloneUnitSource{
			Unit:  service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: id},
			Shard: NewTenantShardUnit(reg, id),
		})
	}
	for _, u := range create {
		if u.Kind != service.BackupUnitTenant || have[u.TenantID] {
			continue
		}
		if newTenant == nil {
			return nil, &TenantHostError{TenantID: u.TenantID, Op: "create", Err: ErrTenantHostUnavailable}
		}
		if err := newTenant(ctx, u.TenantID); err != nil {
			return nil, &TenantHostError{TenantID: u.TenantID, Op: "create", Err: err}
		}
		have[u.TenantID] = true
		out = append(out, service.StandaloneUnitSource{
			Unit:    service.BackupUnit{Kind: service.BackupUnitTenant, TenantID: u.TenantID},
			Shard:   NewTenantShardUnit(reg, u.TenantID),
			Created: true,
		})
	}
	return out, nil
}
