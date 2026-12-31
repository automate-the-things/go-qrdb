package server

import (
	"context"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// RaftTenantKeyrings supplies a raft backup's carried tenant keyrings (plan
// 1777 F18, option (b)): for each unsealed, system-managed volume tenant
// whose holders hold recovery keys, its recovery keyring, the root key sealed
// under the tenant's own recovery domain only. A system-managed barrier's
// record is sealed under the node's system barrier, which a wiped node
// cannot open; nothing sealed under the operator or system key travels
// (ruling 1888, DS-11434). A tenant without recovery keys carries nothing.
type RaftTenantKeyrings struct {
	Barriers *seal.BarrierRegistry
}

// RaftTenantKeyrings implements service.RaftTenantKeyringSource.
func (r RaftTenantKeyrings) RaftTenantKeyrings(ctx context.Context) ([]service.RaftTenantKeyring, error) {
	if r.Barriers == nil {
		return nil, nil
	}
	ids := r.Barriers.ListTenants()
	sort.Strings(ids)
	var out []service.RaftTenantKeyring
	for _, id := range ids {
		tb, err := r.Barriers.Tenant(id)
		if err != nil || tb.IsSealed() || tb.Status().Strategy != seal.StrategySystemBarrier {
			continue
		}
		b := tb.Barrier()
		has, err := b.HasRecoveryKeys(ctx)
		if err != nil {
			return nil, &service.BackupTenantKeyUnavailableError{TenantID: id, Err: err}
		}
		if !has {
			continue
		}
		keyring, err := b.ExportRecoveryKeyring(ctx)
		if err != nil {
			return nil, &service.BackupTenantKeyUnavailableError{TenantID: id, Err: err}
		}
		out = append(out, service.RaftTenantKeyring{TenantID: id, AutoUnseal: true, Keyring: keyring})
	}
	return out, nil
}
