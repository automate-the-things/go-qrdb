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

package protection

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// The values of BarrierProtection.OpenedBy.
const (
	openedByCredential = "credential"
	openedByProvider   = "provider"
	openedByNode       = "node"
)

// poolSource reads a volume pool's catalog record. *volume.Catalog satisfies
// it.
type poolSource interface {
	GetPool(ctx context.Context, name string) (*volume.PoolDetail, error)
}

// providerSource finds a volume provider by name. volume.Registry satisfies
// it.
type providerSource interface {
	Lookup(name string) (volume.Provider, error)
}

// VolumePool reports how pool's volumes are protected on this node: whether
// they are encrypted, with which cipher, and what holds the volume key. The
// stores placed on the pool have barriers of their own, which TenantStore
// reports, so the Raft log and the credential store are not part of a pool's
// report. A pool whose provider is not registered on this node is an error.
func (r *Reporter) VolumePool(ctx context.Context, pool string) (*Report, error) {
	detail, err := r.VolumePools.GetPool(ctx, pool)
	if err != nil {
		return nil, err
	}
	provider, err := r.VolumeProviders.Lookup(detail.Provider)
	if err != nil {
		return nil, err
	}
	report := &Report{Subject: Subject{VolumePool: pool}, NodeID: r.NodeID}
	lockable, ok := provider.(volume.LockableProvider)
	if !ok {
		return report, nil
	}
	encrypted := lockable.OpensLockable()
	report.Encrypted = &encrypted
	if !encrypted {
		return report, nil
	}
	if report.Barrier, err = r.volumeKeyBarrier(ctx); err != nil {
		return nil, err
	}
	if reporter, ok := provider.(volume.CipherReporter); ok {
		if report.VolumeCipher, err = reporter.VolumeCipher(ctx, pool); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return report, nil
}

// volumeKeyBarrier reports what holds this node's volume keys: the injected
// key provider, else the node barrier they derive from. A volume.KeyProvider
// states neither a key reference nor a custody, so neither is reported for it.
func (r *Reporter) volumeKeyBarrier(ctx context.Context) (BarrierProtection, error) {
	if r.VolumeKeys != nil {
		return BarrierProtection{OpenedBy: openedByProvider}, nil
	}
	out, err := r.nodeBarrier(ctx)
	if err != nil || out.Strategy == "" {
		return out, err
	}
	terms, err := namedStrategyTerms(out.Strategy)
	if err != nil {
		return BarrierProtection{}, err
	}
	out.OpenedBy = openedByNode
	if terms.Credential != seal.CredentialNone {
		out.OpenedBy = openedByCredential
	}
	return out, nil
}
