// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/internal/migratefault"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// migrateStagingSuffix names the staging root-key path for a tenant migration.
const migrateStagingSuffix = ".migrating"

// MigrateEncryption migrates a single IsolationVolume tenant's dedicated barrier
// from none to a keyed strategy, re-encrypting all of its at-rest data in place
// — the tenant Host's state-machine Pebble and Raft WAL, and every dedicated
// raft shard the tenant runs beside it (its home group, tenantShardRecode) —
// then transitioning the live tenant barrier to the keyed strategy. The tenant
// Host and the shards are quiesced (closed) for the duration and reopened keyed
// afterwards; only this tenant is affected.
//
// opts.TargetStrategy must be a keyed strategy. The migration is crash-safe via
// the tenant barrier's journal: copy -> verify -> atomic swap -> adopt key.
func (r *TenantHostRegistry) MigrateEncryption(ctx context.Context, tenantID string, opts seal.MigrationOptions) (err error) {
	if r == nil || r.barrierReg == nil || r.tenants == nil {
		return &TenantHostError{TenantID: tenantID, Op: "migrate", Err: ErrTenantHostUnavailable}
	}
	if verr := opts.Validate(); verr != nil {
		return verr
	}

	// Guard against a concurrent lazy Host (re)build for the whole recycle: while
	// set, Services returns ErrTenantMigrationInProgress instead of wrapping a new
	// host with the stale source barrier. Cleared explicitly before the final
	// Attach (once the keyed barrier is installed) and via defer on any error path.
	//
	// The claim is exclusive: a second MigrateEncryption of the same tenant
	// is refused while the first runs, so the journal check below and the
	// mint that follows it cannot interleave with another run's. The token
	// is this run's own, so its release never clears a later run's claim.
	claim := new(byte)
	if _, running := r.migrating.LoadOrStore(tenantID, claim); running {
		return &TenantHostError{TenantID: tenantID, Op: "migrate", Err: seal.ErrMigrationInProgress}
	}
	defer r.migrating.CompareAndDelete(tenantID, claim)
	// The tenant's dedicated raft shards -- its home group -- run beside the
	// Host under the same barrier: hold them stopped until the keyed barrier is
	// installed. keyedSealed is set once a Shamir target installs a SEALED keyed
	// barrier, when a shard that cannot start for that reason is the expected
	// state pending the holders' quorum, not a migration failure. The release
	// runs after the finalize defer below, so a failed migration's shards start
	// under the rolled-back barrier.
	shards := r.raftShards.Load().beginTenantShardRecode(tenantID)
	keyedSealed := false
	defer func() {
		if rerr := shards.Release(ctx, keyedSealed); rerr != nil && err == nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-reattach-shards", Err: rerr}
		}
	}()

	tb, err := r.barrierReg.GetTenant(tenantID)
	if err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-barrier-lookup", Err: err}
	}
	source := tb.Barrier()
	if source == nil {
		// Registered tenant whose inner barrier isn't built/attached yet — return a
		// typed error rather than nil-deref in MintKeyedSibling below.
		return &TenantHostError{TenantID: tenantID, Op: "migrate-barrier-lookup", Err: ErrTenantHostUnavailable}
	}

	// A journal that is not terminal belongs to a migration that has not
	// finished: one past its commit whose store swap failed keeps its
	// staging root key, the only key some swapped stores are under, until
	// the journal's recovery adopts it. Refuse here, before the home hold
	// and before either mint path below clears the staging path.
	if existing, lerr := source.LoadMigrationJournal(ctx); lerr != nil {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-journal", Err: lerr}
	} else if existing != nil && !existing.Terminal() {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-journal", Err: seal.ErrMigrationInProgress}
	}

	dataRoot, err := r.tenants.dataRootOf(ctx, tenantID)
	if err != nil {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-data-root", Err: err}
	}
	if dataRoot == "" {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-data-root", Err: ErrTenantDataRootUnset}
	}

	// The IsolationVolume tenant Host roots its Raft state under
	// {dataRoot}/databases: the WAL at .../wal and the state-machine Pebble at
	// .../nodehost/snapshots/shard-{ShardKV} (see newTenantHost + host.go).
	hostRoot := filepath.Join(dataRoot, "databases")
	walDir := filepath.Join(hostRoot, "wal")
	smDir := filepath.Join(hostRoot, "nodehost", "snapshots", fmt.Sprintf("shard-%d", shard.ShardKV))

	var j *seal.MigrationJournal
	adopted := false
	// installed is set once the keyed barrier replaces the source in the
	// registry: until then the source barrier is still registered, and a
	// released hold would let a home open through it over swapped files.
	installed := false
	// Quiesce the standalone home before the target is minted -- a Shamir
	// mint distributes the new key's shares to the Security Officers, which
	// must not happen for a migration the home then refuses. Drain the home
	// store's admitted operations (the migrating guard above refuses new
	// ones until the keyed barrier is installed), then close the home,
	// flushing it under the tenant's key, and keep it closed -- an unseal of
	// the source below would otherwise reopen it -- until the keyed barrier
	// is installed. The home's store directory is read under the hold, so no
	// open can create the home after it is read: a standalone tenant's home
	// (lifecycle.LocalTenantHomes) is a Pebble store of its own, every file
	// encrypted under the tenant's barrier, and is re-encrypted and swapped
	// with the Host's stores (a raft tenant's home group is one of its
	// shards, and has none). A home the migration cannot re-encrypt (memory,
	// objstore) is refused by the hold, before anything is minted or
	// swapped.
	if derr := r.drainHomeOps(ctx, tenantID); derr != nil {
		return derr
	}
	homeDir, releaseHome, herr := r.holdLocalHome(tenantID)
	if herr != nil {
		return &TenantHostError{TenantID: tenantID, Op: "migrate-quiesce-home", Err: herr}
	}
	// The hold is released on return, except after a failure past the point
	// of no return before the keyed barrier is installed in the registry:
	// the home's files may already be swapped for copies under a key the
	// registered barrier does not hold, so the home stays closed until the
	// journal's recovery completes the migration.
	defer func() {
		if j != nil && j.Committed() && !installed {
			r.retainHomeRelease(tenantID, source, dataRoot, releaseHome)
			return
		}
		releaseHome()
	}()
	hasHome := homeDir != ""

	// Mint the keyed target over the tenant barrier's exact backend + config.
	var target *seal.StorageBarrier
	if opts.TargetStrategy == seal.StrategyShamir {
		// The Shamir target requires the direct-mode ceremony (mint + M-of-N
		// split to enrolled Security Officers in one step); the generic
		// MintKeyedSibling path cannot represent it — see its doc comment.
		target, _, err = source.MintKeyedShamirSibling(ctx, migrateStagingSuffix, opts.ShamirThreshold, opts.ShamirTotal)
		if err != nil {
			return &TenantHostError{TenantID: tenantID, Op: "migrate-mint", Err: err}
		}
	} else {
		mintStrat, merr := keyedTenantStrategy(opts)
		if merr != nil {
			return merr
		}
		target, err = source.MintKeyedSibling(ctx, migrateStagingSuffix, mintStrat, opts.Credentials)
		if err != nil {
			return &TenantHostError{TenantID: tenantID, Op: "migrate-mint", Err: err}
		}
	}
	// Remove the staging keyed root-key blob + zero its key enclave on return
	// (success: redundant after adopt; failure: rollback). Mint is itself
	// idempotent against a leftover blob; this keeps the backend clean. A
	// failure past the point of no return (a committed journal) before the
	// root key is adopted keeps the blob: the journal's recovery rolls the
	// migration forward with it, and some stores are already re-encrypted
	// under it.
	defer func() {
		if j != nil && j.Committed() && !adopted {
			return
		}
		_ = target.DeleteRootKey(ctx)
	}()
	defer func() { _ = target.Close() }()

	j, err = source.BeginMigration(ctx, opts)
	if err != nil {
		return err
	}
	j.StagingRootKeyPath = target.RootKeyPath()
	// Record the directories the commit swaps so a crash-recovery pass can roll
	// the swaps forward (or back) from the journal alone. The Host's snapshots
	// ride the smDir swap; the shards' are staged in the shared host tree and
	// recorded as the copy stages them.
	j.StoreDirs = append([]string{smDir, walDir}, shards.StoreDirs()...)
	if hasHome {
		j.StoreDirs = append(j.StoreDirs, homeDir)
	}
	// The tenant's verifiable logs -- entries, tree state and signing keys --
	// sit in the barrier's own backend, in their own keyspace
	// (service.BarrierLogKeyspace) beside the root key and this journal: they
	// are re-encrypted record by record into a staging keyspace the commit
	// copies over them. So are the home records earlier builds kept in the
	// same backend under the tenant.HomeName keyspace: this build refuses to
	// open a home over them (lifecycle.ErrLegacyHomeRecords), and a
	// migration must not leave them under the source key or in plaintext.
	j.StagedRecords = []seal.StagedRecords{{
		Prefix:        tenant.HomeName + "/",
		StagingPrefix: target.RootKeyPath() + "/records/",
	}, {
		Prefix:        service.BarrierLogKeyspace + "/",
		StagingPrefix: target.RootKeyPath() + "/vlog-records/",
	}}
	// Registered BEFORE the first CheckpointMigration so any post-begin failure
	// rolls the journal to terminal PhaseFailed — else a leftover non-terminal
	// journal wedges the next BeginMigration with ErrMigrationInProgress.
	defer func() {
		if err != nil && !j.Committed() {
			shards.Discard()
			_ = source.RollbackStagedRecords(ctx, j.StagedRecords)
			for _, dir := range j.StoreDirs {
				_ = os.RemoveAll(dir + database.KeyedDirSuffix)
			}
			j.Phase = seal.PhaseFailed
			_ = source.CheckpointMigration(ctx, j)
			_ = source.FinishMigration(ctx)
		}
	}()
	if cerr := source.CheckpointMigration(ctx, j); cerr != nil {
		err = cerr
		return err
	}
	r.migrationPhase(tenantID, j.Phase)

	// Quiesce: the standalone home is already held closed (above); stop the
	// tenant's shards, then close the tenant Host, releasing its locks on the
	// SM Pebble + WAL. The home store and the shards stop first: the Host's
	// close below seals the barrier they write through.
	if qerr := shards.Quiesce(); qerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-quiesce-shards", Err: qerr}
		return err
	}
	if cerr := r.Close(tenantID); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-quiesce", Err: cerr}
		return err
	}

	// Closing the Host sealed the quicraft barrier underlying `source`: the Host
	// owns the lifecycle of the barrier it was given via WithBarrier and zeroes
	// its keys on Close. That leaves the source StorageBarrier wrapper's state
	// desynced from its now-sealed inner barrier, so re-sync (Seal) and re-unseal
	// it before the at-rest re-encryption reads the source data. The source is
	// either StrategyNone (plaintext) or StrategySystemBarrier (auto-unseal via
	// the system barrier). Both accept empty Credentials: StrategyNone ignores them
	// entirely; StrategySystemBarrier derives unseal authority from the system
	// barrier (always unsealed at this point), not from user-supplied credentials.
	_ = source.Seal()
	if uerr := source.Unseal(ctx, seal.Credentials{}); uerr != nil && !errors.Is(uerr, seal.ErrAlreadyUnsealed) {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-reunseal-source", Err: uerr}
		return err
	}

	srcEnc := atrest.New(source)
	dstEnc := atrest.New(target)

	// Copy phase: re-encrypt the SM Pebble + the WAL into keyed siblings.
	j.Phase = seal.PhaseCopying
	if cerr := source.CheckpointMigration(ctx, j); cerr != nil {
		err = cerr
		return err
	}
	r.migrationPhase(tenantID, j.Phase)
	smKeyed := smDir + database.KeyedDirSuffix
	_ = os.RemoveAll(smKeyed)
	recode := database.ReencryptPebbleStore
	if opts.Mechanism == seal.MechanismInPlace {
		recode = database.ReencryptStoreFiles
	}
	if _, cerr := recode(ctx, smDir, srcEnc, smKeyed, dstEnc); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-recode-sm", Err: cerr}
		return err
	}
	if hasHome {
		homeKeyed := homeDir + database.KeyedDirSuffix
		_ = os.RemoveAll(homeKeyed)
		if _, cerr := recode(ctx, homeDir, srcEnc, homeKeyed, dstEnc); cerr != nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-recode-home", Err: cerr}
			return err
		}
	}
	walKeyed := walDir + database.KeyedDirSuffix
	_ = os.RemoveAll(walKeyed)
	// The volume tenant's snapshot directories sit UNDER smDir (the host's
	// nodehost/snapshots/shard tree), so re-encrypt each snapshot's data file
	// into the matching path inside smKeyed. The SwapStoreDir(smDir) below then
	// makes the keyed snapshot live, and a rolled-back migration discards it with
	// smKeyed — no separate snapshot commit is required, so the staged slice is
	// intentionally ignored here.
	snapDest := func(snapDir string) string {
		return filepath.Join(strings.Replace(snapDir, smDir, smKeyed, 1), database.SnapshotDataFile)
	}
	if _, _, cerr := database.ReencryptWALStore(walDir, source, walKeyed, target, snapDest); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-recode-wal", Err: cerr}
		return err
	}
	if cerr := shards.Copy(ctx, source, target, recode, func(staged []database.StagedSnapshot) error {
		j.StagedSnapshots = staged
		return source.CheckpointMigration(ctx, j)
	}); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-recode-shards", Err: cerr}
		return err
	}
	for _, rec := range j.StagedRecords {
		if _, cerr := source.StageMigratedRecords(ctx, target, rec); cerr != nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-recode-records", Err: cerr}
			return err
		}
	}

	// Verify the SM Pebble round-trip (no data loss). The WAL is verified
	// implicitly by the host reopen below, which replays it into the keyed SM.
	j.Phase = seal.PhaseVerifying
	if cerr := source.CheckpointMigration(ctx, j); cerr != nil {
		err = cerr
		return err
	}
	r.migrationPhase(tenantID, j.Phase)
	if verr := database.VerifyReencryptedStore(ctx, smDir, srcEnc, smKeyed, dstEnc); verr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-verify-sm", Err: verr}
		return err
	}
	if hasHome {
		if verr := database.VerifyReencryptedStore(ctx, homeDir, srcEnc, homeDir+database.KeyedDirSuffix, dstEnc); verr != nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-verify-home", Err: verr}
			return err
		}
	}
	if verr := shards.Verify(ctx, source, target); verr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-verify-shards", Err: verr}
		return err
	}
	for _, rec := range j.StagedRecords {
		if verr := source.VerifyMigratedRecords(ctx, target, rec); verr != nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-verify-records", Err: verr}
			return err
		}
	}

	// Commit (point of no return): swap every dir, commit the shards' staged
	// snapshots and the staged barrier records, then adopt the keyed root key.
	j.Phase = seal.PhaseCommitting
	if cerr := source.CheckpointMigration(ctx, j); cerr != nil {
		err = cerr
		return err
	}
	r.migrationPhase(tenantID, j.Phase)
	for _, dir := range j.StoreDirs {
		if serr := r.swapDir(dir); serr != nil {
			err = &TenantHostError{TenantID: tenantID, Op: "migrate-swap-store", Err: serr}
			return err
		}
	}
	if cerr := shards.CommitSnapshots(ctx); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-commit-snapshots", Err: cerr}
		return err
	}
	if cerr := source.CommitStagedRecords(ctx, j.StagedRecords); cerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-commit-records", Err: cerr}
		return err
	}
	if aerr := source.AdoptMigratedRootKey(ctx, target); aerr != nil {
		err = aerr
		return err
	}
	adopted = true
	for _, dir := range j.StoreDirs {
		database.RemoveStoreBackup(dir)
	}

	// Replace the live (none) tenant barrier with a keyed one reopened from the
	// now-keyed canonical root key, then drop the staging blob.
	reopenStrat, serr := reopenStrategyFor(opts)
	if serr != nil {
		err = serr
		return err
	}
	keyed, rerr := source.ReopenKeyed(ctx, reopenStrat, opts.Credentials)
	if rerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-reopen-barrier", Err: rerr}
		return err
	}
	replace := r.barrierReg.ReplaceTenantBarrier
	if r.replaceBarrier != nil {
		replace = r.replaceBarrier
	}
	if perr := replace(tenantID, seal.WrapTenantBarrier(tenantID, keyed)); perr != nil {
		_ = keyed.Close()
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-replace-barrier", Err: perr}
		return err
	}
	installed = true
	keyedSealed = keyed.IsSealed()

	j.Phase = seal.PhaseComplete
	_ = source.CheckpointMigration(ctx, j)
	_ = source.FinishMigration(ctx)

	// The keyed barrier is now installed. The claim is kept until this call
	// returns (its defer releases it), after the staging cleanup and the
	// shards' release: a second migration cannot start in between, and the
	// eager reattach below is this migration's own (attachUnderMigration).

	// A Shamir target reopens SEALED (see ReopenKeyed): by design it never
	// auto-unseals from disk, migration or not. The migration itself is
	// complete and the keyed barrier is installed; the tenant Host stays
	// detached until a share-holder quorum unseals it (TenantBarrierQuorumSubmit,
	// the same mechanism as a fresh Shamir init) —
	// the next Services()/Attach call (request-driven or operator-driven)
	// naturally retries and succeeds once unsealed. Skipping the eager Attach
	// here is expected, not a failure.
	if keyed.IsSealed() {
		r.logger.Info("tenant encryption migration complete; barrier sealed pending Shamir quorum",
			"tenant", tenantID, "strategy", string(opts.TargetStrategy))
		return nil
	}

	// Reopen the tenant Host eagerly under the keyed barrier; this also verifies
	// the WAL re-encryption by replaying it into the keyed state machine.
	if aerr := r.attachUnderMigration(ctx, tenantID, claim); aerr != nil {
		err = &TenantHostError{TenantID: tenantID, Op: "migrate-reopen-host", Err: aerr}
		return err
	}
	if r.onMigrationReattached != nil {
		r.onMigrationReattached(tenantID)
	}
	r.logger.Info("tenant encryption migration complete",
		"tenant", tenantID, "strategy", string(opts.TargetStrategy))
	return nil
}

// swapDir swaps dir for its re-encrypted copy (database.SwapStoreDir, or the
// test hook swapStoreDir when set).
func (r *TenantHostRegistry) swapDir(dir string) error {
	if r.swapStoreDir != nil {
		return r.swapStoreDir(dir)
	}
	if fault := migratefault.SwapStoreDir(); fault != nil {
		return fault(dir)
	}
	return database.SwapStoreDir(dir)
}

// retainedHome is the standalone-home hold of a migration that failed past
// its commit before its keyed barrier was installed: source is the barrier
// the migration ran from, dataRoot the data root of the store it migrated
// (the store whose journal its recovery rolls forward), release ends the
// hold. retries counts the journal reads that failed since the last one
// that succeeded (retryRetainedRelease).
type retainedHome struct {
	source   *seal.StorageBarrier
	dataRoot string
	release  func()
	retries  atomic.Int32
}

// retainHomeRelease keeps tenantID's home held after its migration from
// source, over the store at dataRoot, failed past the point of no return,
// until the journal's recovery installs a barrier the home can open under
// (releaseRetainedHome). A hold already retained for the tenant is released
// first: only the latest migration's hold can be outstanding.
func (r *TenantHostRegistry) retainHomeRelease(tenantID string, source *seal.StorageBarrier, dataRoot string, release func()) {
	held := &retainedHome{source: source, dataRoot: filepath.Clean(dataRoot), release: release}
	if prev, loaded := r.retainedHomes.Swap(tenantID, held); loaded {
		if p, ok := prev.(*retainedHome); ok {
			p.release()
		}
	}
	r.retainedObserve.Do(func() { r.barrierReg.OnTenantUnsealed(r.releaseRetainedHome) })
	// A recovery may already have installed and unsealed the barrier.
	r.releaseRetainedHome(context.Background(), tenantID)
}

// releaseRetainedHome releases tenantID's retained home hold once the
// registered barrier is not the failed migration's source, was registered
// over the migration's own store (its data root) and carries no unfinished
// migration journal: that registration ran the journal's recovery, which
// rolled the migration forward, and the barrier it installed is the one the
// home's files are under. A barrier registered over any other store -- whose
// backend has no journal of this migration -- the source itself, a sealed
// barrier or an unfinished journal keeps the hold. A journal read that
// fails is retried while the hold and the barrier stay current
// (retryRetainedRelease), so a transient failure does not strand the home
// until the next seal cycle.
func (r *TenantHostRegistry) releaseRetainedHome(ctx context.Context, tenantID string) {
	v, ok := r.retainedHomes.Load(tenantID)
	if !ok {
		return
	}
	held, ok := v.(*retainedHome)
	if !ok {
		return
	}
	root, tb, ok := r.barrierReg.VolumeTenantDataRoot(tenantID)
	if !ok || tb == nil || root == "" || filepath.Clean(root) != held.dataRoot {
		return
	}
	b := tb.Barrier()
	if b == nil || b == held.source || b.IsSealed() {
		return
	}
	j, jerr := r.loadRetainedJournal(ctx, tenantID, b)
	if jerr != nil {
		r.logger.Warn("tenant home stays held: the recovered barrier's migration journal could not be read; retrying",
			"tenant", tenantID, "error", jerr.Error())
		r.retryRetainedRelease(tenantID, held, b)
		return
	}
	held.retries.Store(0)
	if j != nil && !j.Terminal() {
		return
	}
	if r.retainedHomes.CompareAndDelete(tenantID, v) {
		held.release()
	}
}

// loadRetainedJournal reads b's migration journal for releaseRetainedHome,
// through the fault a test installed (migratefault.JournalReadFault) when
// there is one.
func (r *TenantHostRegistry) loadRetainedJournal(ctx context.Context, tenantID string, b *seal.StorageBarrier) (*seal.MigrationJournal, error) {
	if fault := migratefault.JournalReadFault(); fault != nil {
		if err := fault(tenantID); err != nil {
			return nil, err
		}
	}
	return b.LoadMigrationJournal(ctx)
}

// retainedReleaseRetryMax caps the backoff between the retries of a
// retained hold's journal read.
const retainedReleaseRetryMax = 30 * time.Second

// retryRetainedRelease schedules another releaseRetainedHome of tenantID
// after a failed journal read of b, backing off from 50ms to
// retainedReleaseRetryMax. The retry runs only while held is still the
// tenant's retained hold and b its registered barrier: a newer hold or
// barrier is checked by its own retainHomeRelease or unseal.
func (r *TenantHostRegistry) retryRetainedRelease(tenantID string, held *retainedHome, b *seal.StorageBarrier) {
	n := held.retries.Add(1)
	delay := retainedReleaseRetryMax
	if n <= 10 {
		delay = min(50*time.Millisecond<<(n-1), retainedReleaseRetryMax)
	}
	time.AfterFunc(delay, func() {
		if v, ok := r.retainedHomes.Load(tenantID); !ok || v != held {
			return
		}
		if tb, err := r.barrierReg.GetTenant(tenantID); err != nil || tb == nil || tb.Barrier() != b {
			return
		}
		r.releaseRetainedHome(context.Background(), tenantID)
	})
}

// migrationPhase reports the durable journal checkpoint phase of tenantID's
// migration to onMigrationPhase, when set.
func (r *TenantHostRegistry) migrationPhase(tenantID string, phase seal.MigrationPhase) {
	if r.onMigrationPhase != nil {
		r.onMigrationPhase(tenantID, phase)
	}
}

// reopenStrategyFor builds the keyed sealing strategy ReopenKeyed uses to
// reconstruct the live tenant barrier after a migration commits. A Shamir
// target reuses the same threshold/total the mint step registered (ReopenKeyed
// special-cases the Shamir ID and does not attempt to unseal); every other
// keyed target uses keyedTenantStrategy's self-contained credential strategy.
func reopenStrategyFor(opts seal.MigrationOptions) (seal.SealingStrategy, error) {
	if opts.TargetStrategy == seal.StrategyShamir {
		return seal.NewShamirStrategy(opts.ShamirThreshold, opts.ShamirTotal)
	}
	return keyedTenantStrategy(opts)
}

// keyedTenantStrategy builds the keyed sealing strategy for a PASSPHRASE-target
// tenant migration, using the same passphrase strategy the boot path registers
// so the sealed blob is unsealable after a restart. A Shamir target does not
// go through this helper — see reopenStrategyFor and MigrateEncryption's
// MintKeyedShamirSibling branch.
func keyedTenantStrategy(opts seal.MigrationOptions) (seal.SealingStrategy, error) {
	switch opts.TargetStrategy {
	case seal.StrategyPassphrase:
		return seal.NewDeferredSoftwareStrategy(), nil
	default:
		return nil, seal.ErrMigrationInvalidTarget
	}
}
