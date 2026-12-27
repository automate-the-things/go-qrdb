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

package node

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// systemPendingAdminCertStore confines the ceremony-initialize ->
// first-boot admin-credential hand-off (go-qrdb#548) to the system tenant's
// identity namespace over the node's own raw KV service -- the SAME
// physical keyspace firstboot's own role and user records live in
// (tenant.IdentityNamespace), so the record can never collide with an
// operator's own "pending-admin-cert" key, and so it survives backup/restore
// the same way the rest of the system tenant's identity data does.
type systemPendingAdminCertStore struct{ kv service.KVServicer }

// PendingAdminCertStore adapts kv -- ordinarily n.Services().KV, the node's
// own raw KV service -- into firstboot.PendingAdminCertStore, confined to the
// system tenant's identity namespace, for FirstBootWithCeremony.
func PendingAdminCertStore(kv service.KVServicer) firstboot.PendingAdminCertStore {
	return systemPendingAdminCertStore{kv: kv}
}

func (s systemPendingAdminCertStore) namespacedKey(key string) string {
	return tenant.IdentityNamespace(tenantid.System) + key
}

// PutIfAbsent implements firstboot.PendingAdminCertStore.
func (s systemPendingAdminCertStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.kv.PutIfAbsent(ctx, s.namespacedKey(key), value)
}

// Get implements firstboot.PendingAdminCertStore.
func (s systemPendingAdminCertStore) Get(ctx context.Context, key string) ([]byte, error) {
	return s.kv.Get(ctx, s.namespacedKey(key))
}

// Put implements firstboot.PendingAdminCertStore.
func (s systemPendingAdminCertStore) Put(ctx context.Context, key string, value []byte) error {
	return s.kv.Put(ctx, s.namespacedKey(key), value)
}

// Delete implements firstboot.PendingAdminCertStore.
func (s systemPendingAdminCertStore) Delete(ctx context.Context, key string) error {
	return s.kv.Delete(ctx, s.namespacedKey(key))
}
