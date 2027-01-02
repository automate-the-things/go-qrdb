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
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// This file covers a settings update that overlaps a catalog read on the same
// node: the read's older record must not put the old setting back, and a
// setting another node wrote must still be adopted. The hooks run on the
// goroutine that made the catalog call, so every order of events is fixed.

const settingsTenant = "tenant-a"

// settingsCatalog is a hookCatalog whose updates can be interrupted too. Each
// hook runs once.
type settingsCatalog struct {
	hookCatalog
	// beforeUpdate runs before the next Update writes its record.
	beforeUpdate func()
	// afterUpdate runs after the next Update has written its record and
	// before its caller sees it return.
	afterUpdate func()
}

func (c *settingsCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	if hook := c.beforeUpdate; hook != nil {
		c.beforeUpdate = nil
		hook()
	}
	err := c.Catalog.Update(ctx, tenantID, name, incarnation, mutate)
	if hook := c.afterUpdate; hook != nil {
		c.afterUpdate = nil
		hook()
	}
	return err
}

// etcdSeen records the etcd settings an EtcdObserver was told.
type etcdSeen struct{ told []*EtcdConfig }

func (s *etcdSeen) observe(_, _ string, cfg *EtcdConfig) error {
	s.told = append(s.told, cfg)
	return nil
}

// newSettingsNodes returns two managers over one shared catalog, both holding
// the raft database "orders" open. local's catalog calls go through the
// returned settingsCatalog, and local's observer calls through the etcdSeen.
func newSettingsNodes(t *testing.T) (local, other *Manager, cat *settingsCatalog, seen *etcdSeen) {
	t.Helper()
	inner, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	require.NoError(t, err)
	cat = &settingsCatalog{hookCatalog: hookCatalog{Catalog: inner}}

	newNode := func(c Catalog) *Manager {
		m := NewManager(nil, t.TempDir())
		m.SetShardIDClaimer(testShardClaimer(t))
		m.SetCatalog(c)
		t.Cleanup(func() { _ = m.Close() })
		return m
	}
	local, other = newNode(cat), newNode(inner)

	ctx := tenantContext(settingsTenant)
	_, err = local.CreateForTenant(ctx, DatabaseConfig{Name: "orders", Backend: BackendRaft})
	require.NoError(t, err)
	_, err = other.GetForTenant(ctx, "orders")
	require.NoError(t, err)

	seen = &etcdSeen{}
	local.SetEtcdObserver(seen.observe)
	return local, other, cat, seen
}

// localOrders returns the entry m holds for "orders", without a catalog read.
func localOrders(t *testing.T, m *Manager) *Database {
	t.Helper()
	db, ok := m.Local("orders", settingsTenant)
	require.True(t, ok, "orders is open on this node")
	return db
}

func enabledEtcd(addr string) *EtcdConfig {
	return &EtcdConfig{Enabled: true, ListenAddr: addr}
}

// settingsUpdate is one kind of settings update and the check that its
// setting is the one a database applies.
type settingsUpdate struct {
	name    string
	update  func(m *Manager) error
	applied func(db *Database) bool
}

func settingsUpdates() []settingsUpdate {
	etcd := enabledEtcd("127.0.0.1:2379")
	ctx := tenantContext(settingsTenant)
	return []settingsUpdate{
		{
			name:    "etcd",
			update:  func(m *Manager) error { return m.UpdateEtcdForTenant(ctx, "orders", etcd) },
			applied: func(db *Database) bool { return sameEtcd(db.ProtocolConfig().Etcd, etcd) },
		},
		{
			name: "mysql and postgresql",
			update: func(m *Manager) error {
				return m.UpdateProtocolForTenant(ctx, "orders", ProtocolConfig{MySQL: true, PostgreSQL: true})
			},
			applied: func(db *Database) bool {
				p := db.ProtocolConfig()
				return p.MySQL && p.PostgreSQL
			},
		},
		{
			name: "sql",
			update: func(m *Manager) error {
				return m.UpdateSQLForTenant(ctx, "orders", &SQLConfig{Concurrency: ConcurrencyPessimistic})
			},
			applied: func(db *Database) bool {
				return db.SQLConfig().EffectiveConcurrency() == ConcurrencyPessimistic
			},
		},
	}
}

// reconcilePath is one way a node reads the catalog and brings its entry in
// line with what it read.
type reconcilePath struct {
	name string
	// afterRead sets the hook that runs once the path has read the record.
	afterRead func(cat *settingsCatalog, hook func())
	run       func(m *Manager) error
}

func reconcilePaths() []reconcilePath {
	afterGet := func(cat *settingsCatalog, hook func()) { cat.afterGet = hook }
	return []reconcilePath{
		{
			name:      "lookup",
			afterRead: afterGet,
			run: func(m *Manager) error {
				_, err := m.GetOwned("orders", settingsTenant)
				return err
			},
		},
		{
			name:      "record follow",
			afterRead: afterGet,
			run: func(m *Manager) error {
				return m.FollowCatalogRecord(context.Background(), settingsTenant, "orders")
			},
		},
		{
			name:      "list",
			afterRead: func(cat *settingsCatalog, hook func()) { cat.afterList = hook },
			run: func(m *Manager) error {
				_, err := m.ListForTenant(tenantContext(settingsTenant))
				return err
			},
		},
	}
}

// TestSettingsUpdate_KeptAgainstARecordReadBeforeIt: a catalog read returns
// the record as it was, a whole settings update runs, and only then is the
// entry reconciled with what the read returned. The entry keeps the updated
// setting, and the etcd observer is not told the old one.
func TestSettingsUpdate_KeptAgainstARecordReadBeforeIt(t *testing.T) {
	for _, path := range reconcilePaths() {
		for _, upd := range settingsUpdates() {
			t.Run(path.name+"/"+upd.name, func(t *testing.T) {
				local, _, cat, seen := newSettingsNodes(t)

				var updateErr error
				ran := false
				path.afterRead(cat, func() {
					ran = true
					updateErr = upd.update(local)
				})
				require.NoError(t, path.run(local))
				require.True(t, ran, "the update ran inside the catalog read")
				require.NoError(t, updateErr)

				assert.True(t, upd.applied(localOrders(t, local)), "the older record put the old setting back")
				for _, cfg := range seen.told {
					assert.NotNil(t, cfg, "the observer was told the setting from before the update")
				}
			})
		}
	}
}

// TestSettingsUpdate_KeptAgainstAReconcileDuringIt: the entry is reconciled
// after the update set its new setting and before the update wrote the
// record, so the record read is the older one, however late it is read.
func TestSettingsUpdate_KeptAgainstAReconcileDuringIt(t *testing.T) {
	for _, path := range reconcilePaths() {
		for _, upd := range settingsUpdates() {
			t.Run(path.name+"/"+upd.name, func(t *testing.T) {
				local, _, cat, seen := newSettingsNodes(t)

				var pathErr error
				ran := false
				cat.beforeUpdate = func() {
					ran = true
					pathErr = path.run(local)
				}
				require.NoError(t, upd.update(local))
				require.True(t, ran, "the reconcile ran inside the update")
				require.NoError(t, pathErr)

				assert.True(t, upd.applied(localOrders(t, local)), "the older record put the old setting back")
				for _, cfg := range seen.told {
					assert.NotNil(t, cfg, "the observer was told the setting from before the update")
				}
			})
		}
	}
}

// TestReconcile_AdoptsAnotherNodesSettingOnce: a setting written through
// another node is adopted by the next reconcile, whichever path it takes, and
// the observer is told it once however many follow.
func TestReconcile_AdoptsAnotherNodesSettingOnce(t *testing.T) {
	for _, path := range reconcilePaths() {
		t.Run(path.name, func(t *testing.T) {
			local, other, _, seen := newSettingsNodes(t)
			updates := settingsUpdates()
			for _, upd := range updates {
				require.NoError(t, upd.update(other))
			}

			for range 3 {
				require.NoError(t, path.run(local))
			}
			for _, upd := range updates {
				assert.True(t, upd.applied(localOrders(t, local)), "the %s setting was not adopted", upd.name)
			}
			require.Len(t, seen.told, 1, "the observer is told an adopted etcd setting once")
			assert.True(t, seen.told[0].Enabled)
		})
	}
}

// TestSettingsUpdate_AdoptsWhatAnotherNodeWroteDuringIt: another node writes
// the etcd setting while this node's SQL update is still in progress, and the
// follow of that change runs inside the update, where it cannot adopt. The
// change has been delivered and is not delivered again: the update adopts it
// as it ends, and the observer is told it once.
func TestSettingsUpdate_AdoptsWhatAnotherNodeWroteDuringIt(t *testing.T) {
	local, other, cat, seen := newSettingsNodes(t)
	ctx := tenantContext(settingsTenant)
	etcd := enabledEtcd("127.0.0.1:2379")

	var otherErr, followErr error
	cat.afterUpdate = func() {
		otherErr = other.UpdateEtcdForTenant(ctx, "orders", etcd)
		followErr = local.FollowCatalogRecord(context.Background(), settingsTenant, "orders")
	}
	require.NoError(t, local.UpdateSQLForTenant(ctx, "orders", &SQLConfig{Concurrency: ConcurrencyPessimistic}))
	require.NoError(t, otherErr)
	require.NoError(t, followErr)

	db := localOrders(t, local)
	assert.Equal(t, ConcurrencyPessimistic, db.SQLConfig().EffectiveConcurrency())
	assert.True(t, sameEtcd(db.ProtocolConfig().Etcd, etcd), "the other node's etcd setting was not adopted")
	require.Len(t, seen.told, 1)
	assert.True(t, sameEtcd(seen.told[0], etcd))
}

// TestSettingsUpdate_NewerSettingFromAnotherNodeWins: another node replaces
// the etcd setting right after this node's update recorded its own. The
// update ends on the record's setting, and the observer is told it once.
func TestSettingsUpdate_NewerSettingFromAnotherNodeWins(t *testing.T) {
	local, other, cat, seen := newSettingsNodes(t)
	ctx := tenantContext(settingsTenant)
	newer := enabledEtcd("127.0.0.1:2380")

	var otherErr error
	cat.afterUpdate = func() { otherErr = other.UpdateEtcdForTenant(ctx, "orders", newer) }
	require.NoError(t, local.UpdateEtcdForTenant(ctx, "orders", enabledEtcd("127.0.0.1:2379")))
	require.NoError(t, otherErr)

	assert.True(t, sameEtcd(localOrders(t, local).ProtocolConfig().Etcd, newer))
	require.Len(t, seen.told, 1)
	assert.True(t, sameEtcd(seen.told[0], newer))
}

// TestSettingsUpdate_SucceedsWhenTheRecordCannotBeReadBack: the update's own
// write is what it reports. A read after it that fails neither fails the
// update nor costs it its setting.
func TestSettingsUpdate_SucceedsWhenTheRecordCannotBeReadBack(t *testing.T) {
	local, _, cat, _ := newSettingsNodes(t)

	cat.afterUpdate = func() { cat.getErr = catalogGetFailedError{} }
	require.NoError(t, local.UpdateSQLForTenant(tenantContext(settingsTenant), "orders", &SQLConfig{Concurrency: ConcurrencyPessimistic}))

	assert.Equal(t, ConcurrencyPessimistic, localOrders(t, local).SQLConfig().EffectiveConcurrency())
}

// TestUpdateEtcd_NotAcknowledgedWhenTheRecordCannotBeReadBack: an etcd update
// is acknowledged only for a database the catalog still records. One whose
// record cannot be read after it says so; this node holds the setting written,
// and the observer is told it once.
func TestUpdateEtcd_NotAcknowledgedWhenTheRecordCannotBeReadBack(t *testing.T) {
	local, _, cat, seen := newSettingsNodes(t)
	etcd := enabledEtcd("127.0.0.1:2379")

	cat.afterUpdate = func() { cat.getErr = catalogGetFailedError{} }
	err := local.UpdateEtcdForTenant(tenantContext(settingsTenant), "orders", etcd)
	var notApplied *SettingsNotAppliedError
	require.ErrorAs(t, err, &notApplied)
	require.ErrorIs(t, err, catalogGetFailedError{})

	assert.True(t, sameEtcd(localOrders(t, local).ProtocolConfig().Etcd, etcd))
	require.Len(t, seen.told, 1)
	assert.True(t, sameEtcd(seen.told[0], etcd))
}

// TestReconcile_ReadsTheRecordAgainBeforeAdopting covers what the second read
// of a changed record can find: an update that overtakes that read too, a
// failure, and a record that is gone.
func TestReconcile_ReadsTheRecordAgainBeforeAdopting(t *testing.T) {
	ctx := tenantContext(settingsTenant)
	pessimistic := &SQLConfig{Concurrency: ConcurrencyPessimistic}

	t.Run("overtaken by an update", func(t *testing.T) {
		local, other, cat, _ := newSettingsNodes(t)
		etcd := enabledEtcd("127.0.0.1:2379")
		require.NoError(t, other.UpdateSQLForTenant(ctx, "orders", pessimistic))

		var updateErr error
		db := localOrders(t, local)
		cat.afterGet = func() {
			cat.afterGet = func() { updateErr = local.updateEtcd(db, etcd) }
		}
		_, err := local.GetOwned("orders", settingsTenant)
		require.NoError(t, err)
		require.NoError(t, updateErr)
		assert.True(t, sameEtcd(db.ProtocolConfig().Etcd, etcd), "the older record put the old etcd setting back")
		assert.Equal(t, ConcurrencyPessimistic, db.SQLConfig().EffectiveConcurrency())
	})

	t.Run("read fails", func(t *testing.T) {
		local, other, cat, _ := newSettingsNodes(t)
		require.NoError(t, other.UpdateSQLForTenant(ctx, "orders", pessimistic))

		cat.afterGet = func() { cat.getErr = catalogGetFailedError{} }
		_, err := local.GetOwned("orders", settingsTenant)
		require.ErrorIs(t, err, catalogGetFailedError{}, "a change that could not be confirmed is retried, not dropped")

		cat.getErr = nil
		db, err := local.GetOwned("orders", settingsTenant)
		require.NoError(t, err)
		assert.Equal(t, ConcurrencyPessimistic, db.SQLConfig().EffectiveConcurrency())
	})

	t.Run("record gone", func(t *testing.T) {
		local, other, cat, _ := newSettingsNodes(t)
		require.NoError(t, other.UpdateSQLForTenant(ctx, "orders", pessimistic))
		db := localOrders(t, local)

		var deleteErr error
		cat.afterGet = func() {
			deleteErr = cat.Delete(ctx, settingsTenant, "orders", db.Incarnation(), "")
		}
		_, err := local.GetOwned("orders", settingsTenant)
		require.NoError(t, deleteErr)
		var notFound *NotFoundError
		require.ErrorAs(t, err, &notFound)
		_, open := local.Local("orders", settingsTenant)
		assert.False(t, open, "the entry of a removed record is released")
	})
}
