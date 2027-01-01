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

package credentials

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// legacyCredentialPrefix is the key prefix the barrier strategy kept its
// records under in each node's own seal store, before the records moved to
// the replicated store. Under it the metadata and version records are keyed
// by the name followed by metaSuffix or versionPrefix+n (splitRecordKey);
// the replicated store keys them under prefixes of their own
// (replicatedKey).
const legacyCredentialPrefix = "credentials/" //nolint:gosec // G101: a key prefix, not a credential

// The migration records are keyed by credential name under prefixes of their
// own: the claim naming the copy the first node to migrate wrote, in the
// replicated store, and this node's note that its copy is settled and its old
// records are being deleted, in its own seal store. A credential name may be
// any non-blank string, '#' included, so every key under credentialPrefix or
// legacyCredentialPrefix is a credential's; a key under neither is none.
const (
	MigrationClaimPrefix      = "__sys:credential-migrations/"
	legacyMigrationNotePrefix = "credential-migrations/"
	// MigrationImportPrefix keys the record of each legacy copy a
	// conflict import committed, MigrationImportPrefix + encodedName(name)
	// + "/" + digest. It lives apart from the credential's records, so a
	// delete of the credential leaves it and a retried import of the same
	// copy still finds it.
	MigrationImportPrefix = "__sys:credential-migration-imports/"
)

// importKey keys the import record of the legacy copy of name with digest.
func importKey(name, digest string) string {
	return MigrationImportPrefix + encodedName(name) + "/" + digest
}

// MigrationResolution is how an operator settles a migration conflict.
type MigrationResolution string

const (
	// MigrationImport writes the kept copy's current value as a new
	// version of the replicated record, retaining the version it replaces,
	// then deletes the kept copy.
	MigrationImport MigrationResolution = "import"
	// MigrationDiscard deletes the kept copy and leaves the replicated
	// record as it is.
	MigrationDiscard MigrationResolution = "discard"
)

// WithLegacyStore names the node-local store that holds this node's records
// under the old credentials/ layout. BindStore migrates them into the bound
// store (docs/credentials/architecture.md, "Prefix migration").
func WithLegacyStore(st Store) Option {
	return func(s *CredentialService) { s.legacy = st }
}

// migrationClaim is the record under migrationClaimPrefix+name.
// It holds the digests of the copy that became the replicated record, never
// a value, so a later node can tell whether its copy is the same one and,
// if not, which parts differ.
type migrationClaim struct {
	Digest   string `json:"digest"`
	Value    string `json:"value"`
	Versions string `json:"versions"`
	Policy   string `json:"policy"`
	// Complete is set once every record of the winning copy is written.
	// Until then a node holding the same copy finishes the write.
	Complete bool `json:"complete"`
	// Deleted marks the claim a DeleteCredential left: a tombstone,
	// always Complete. Every legacy copy of the name predates the delete,
	// so a migration that finds it deletes its copy and installs nothing.
	Deleted bool `json:"deleted,omitempty"`
	// MoveID is the move ID of the MoveCredential whose source deletion
	// wrote this tombstone, empty for any other delete. A move whose
	// delete reports an error reads it back: its own ID means the delete
	// applied, whatever was stored under the name since.
	MoveID string `json:"move_id,omitempty"`
}

// credentialRecord is one credential's records, keyed by the suffix after
// its name: "" for the current value, metaSuffix, and versionPrefix+n.
type credentialRecord map[string][]byte

// claim computes the digests of r.
func (r credentialRecord) claim() migrationClaim {
	suffixes := make([]string, 0, len(r))
	for k := range r {
		suffixes = append(suffixes, k)
	}
	sort.Strings(suffixes)

	all, versions := sha256.New(), sha256.New()
	for _, k := range suffixes {
		// The record values are hashed in place, from the buffers r owns
		// and its wipe zeroes: no string or other copy of a plaintext
		// value is made.
		writeField(all, []byte(k))
		writeField(all, r[k])
		if strings.HasPrefix(k, versionPrefix) {
			writeField(versions, []byte(k))
			writeField(versions, r[k])
		}
	}
	value := sha256.New()
	if v, ok := r[""]; ok {
		writeField(value, v)
	}
	policy := sha256.New()
	if raw, ok := r[metaSuffix]; ok {
		var m credentialMeta
		if err := json.Unmarshal(raw, &m); err != nil {
			writeField(policy, raw)
		} else {
			hist, _ := json.Marshal(struct {
				Current uint64                `json:"c"`
				History []credentialMetaEntry `json:"h"`
			}{m.CurrentVersion, m.History})
			writeField(versions, hist)
			pol, _ := json.Marshal(m.Policy)
			writeField(policy, pol)
		}
	}
	return migrationClaim{
		Digest:   sumAndClear(all),
		Value:    sumAndClear(value),
		Versions: sumAndClear(versions),
		Policy:   sumAndClear(policy),
	}
}

// sumAndClear returns h's digest in hex, then overwrites the input h still
// buffers: a hash keeps the tail of its input, short of a block, until more
// arrives, and that tail may be a plaintext value. One block of zeros
// completes and processes the pending block and leaves a pending tail of
// zeros in its place.
func sumAndClear(h hash.Hash) string {
	sum := hex.EncodeToString(h.Sum(nil))
	_, _ = h.Write(make([]byte, h.BlockSize()))
	return sum
}

// writeField writes s length-prefixed, so field boundaries are unambiguous.
func writeField(w interface{ Write([]byte) (int, error) }, b []byte) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(b)))
	_, _ = w.Write(n[:])
	_, _ = w.Write(b)
}

// legacyCopy is one credential as this node's legacy store holds it.
type legacyCopy struct {
	record credentialRecord
	// settled reports this node's migration note: the copy was migrated or
	// resolved and only its deletion was interrupted.
	settled bool
}

// BindStore attaches the store the barrier strategy keeps its records in,
// replacing any store the service was built with. A node calls it once the
// system shard's replicated KV exists (lifecycle.BuildServices), with
// lifecycle.NewReplicatedSealBackend over that KV, so every node reads and
// conditionally writes the same records. A nil st is refused with
// ErrNilStore. A manual-strategy service keeps no records and ignores it.
//
// When the service has a legacy store (WithLegacyStore), BindStore then
// migrates this node's old credentials/ records into st (MigrateLegacy). A
// migration that cannot finish, such as one whose legacy store is still
// sealed or one bound before the system shard has a leader, leaves the store
// bound and is logged, so the bind error is only ErrNilStore. It runs again
// before the next ordinary operation (store, retrieve, list, rotate, delete,
// the policy verbs and RotateDue, through ensureMigrated), which returns the
// migration's error and does nothing else until it finishes, and on the next
// MigrateLegacy, ListMigrationConflicts or ResolveMigrationConflict.
//
// The switch waits for the credential operations already in flight, which
// finish against the old store; operations admitted after it use st. A
// ctx that ends during that wait returns ctx.Err() and leaves the old
// store bound.
func (s *CredentialService) BindStore(ctx context.Context, st Store) error {
	if isTypedNilStore(st) {
		return ErrNilBarrier
	}
	if err := s.publishStore(ctx, st, nil); err != nil {
		return err
	}
	if err := s.MigrateLegacy(ctx); err != nil {
		s.logger.Error("credential migration from the node-local layout did not finish",
			slog.String("error", err.Error()))
	}
	return nil
}

// publishStore binds st and records from as its pending move (nil: none;
// a move an earlier BindStoreFrom left pending was into the store this
// binding replaces) in one section that holds admitMu exclusive: the
// operations admitted before it finish against the old store, and those
// admitted after it see the new store together with its pending move. A
// ctx that ends while it waits leaves the binding unchanged.
func (s *CredentialService) publishStore(ctx context.Context, st, from Store) error {
	st, err := s.openStore(st)
	if err != nil {
		return err
	}
	if err := s.admitMu.LockContext(ctx); err != nil {
		return err
	}
	defer s.admitMu.Unlock()
	// No admitted operation holds layoutMu now, so this does not wait on
	// storage I/O.
	s.layoutMu.Lock()
	defer s.layoutMu.Unlock()
	if err := s.store.bind(s.sealStore(st)); err != nil {
		return err
	}
	s.layoutFrom = s.sealStore(from)
	if h := s.testHooks.bindPublished; h != nil {
		h()
	}
	return nil
}

// MigrateLegacy moves this node's records from the legacy store's old
// credentials/ layout to the bound store, per credential name, under
// ruling 279 option A:
//
//   - the first node to migrate a name wins: its copy becomes the
//     replicated record;
//   - a later node whose copy is byte-identical in value, versions and
//     policy deletes its old records;
//   - a later node whose copy differs keeps its old records untouched and
//     reports a CredentialMigrationConflictError to the log, the audit log
//     and ListMigrationConflicts.
//
// It runs once per service and is idempotent: a run interrupted at any
// point and run again reaches the same result. A service with no legacy
// store, or of the manual strategy, has nothing to migrate. Waiting for the
// migration lock honours ctx, and the migration's storage I/O is bounded by
// the rotation attempt timeout when one is set.
func (s *CredentialService) MigrateLegacy(ctx context.Context) error {
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return err
	}
	defer s.admitMu.RUnlock()
	if err := s.ensureLayoutMoved(ctx); err != nil {
		return err
	}
	if err := s.migrateMu.LockContext(ctx); err != nil {
		return err
	}
	defer s.migrateMu.Unlock()
	mctx, cancel := s.migrationContext(ctx)
	defer cancel()
	return s.migrateLocked(mctx)
}

// migrationContext bounds migration and layout-move I/O run under
// migrateMu or layoutMu by rotationAttemptTimeout, when set: every
// credential operation waits on those locks, and a caller such as the
// rotation scheduler sets no deadline of its own.
func (s *CredentialService) migrationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.rotationAttemptTimeout > 0 {
		return context.WithTimeout(ctx, s.rotationAttemptTimeout)
	}
	return ctx, func() {}
}

// ensureMigrated runs the migration when it has not finished, before an
// ordinary operation reads or writes credentials: a migration that failed
// when the store was bound (the system shard had no leader yet) would
// otherwise leave this node's records out of reach until an operator asked
// for the conflicts. A finished migration, with or without conflicts, costs
// one lock and no store read. The error is the migration's, as an
// OperationError with Op "migrate"; the caller serves nothing over a store
// the node's own records have not reached. It takes migrateMu, so nothing
// the migration or the resolve verbs call may call it. Waiting for migrateMu
// honours ctx (a cancelled caller returns ctx's error, as the OperationError
// cause), and the migration I/O run under it is bounded by the rotation
// attempt timeout when one is set.
func (s *CredentialService) ensureMigrated(ctx context.Context) (release func(), err error) {
	// Admission first: a store (re)binding waits for the operations
	// admitted before it, and those admitted after it see its pending move.
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return nil, &OperationError{Op: "migrate", Cause: err}
	}
	if h := s.testHooks.afterAdmit; h != nil {
		h()
	}
	if err := s.ensureMigratedAdmitted(ctx); err != nil {
		s.admitMu.RUnlock()
		return nil, err
	}
	return s.admitMu.RUnlock, nil
}

// ensureMigratedAdmitted finishes a pending store move and the migration
// for an operation that holds admitMu shared.
func (s *CredentialService) ensureMigratedAdmitted(ctx context.Context) error {
	if err := s.ensureLayoutMoved(ctx); err != nil {
		return s.withholdLayoutConflict(err)
	}
	if s.legacy == nil || s.strategy != StrategyBarrier {
		return nil
	}
	// A caller whose ctx ends while another holds the lock leaves the
	// wait: a stalled holder cannot queue a cancelled RotateDue.
	if err := s.migrateMu.LockContext(ctx); err != nil {
		return &OperationError{Op: "migrate", Cause: err}
	}
	defer s.migrateMu.Unlock()
	if s.migrated {
		return nil
	}
	// The retry holds the lock every credential operation takes first, and
	// a caller such as the rotation scheduler sets no deadline: bound it,
	// so a store that never answers cannot hold them all.
	rctx, cancel := s.migrationContext(ctx)
	defer cancel()
	if err := s.migrateLocked(rctx); err != nil {
		if cerr := rctx.Err(); cerr != nil && !errors.Is(err, cerr) {
			err = errors.Join(cerr, err)
		}
		return &OperationError{Op: "migrate", Cause: err}
	}
	return nil
}

// migrateLocked runs the migration unless it already ran. Callers hold
// migrateMu.
func (s *CredentialService) migrateLocked(ctx context.Context) error {
	if s.migrated || s.legacy == nil || s.strategy != StrategyBarrier {
		return nil
	}
	copies, err := s.loadLegacy(ctx, "")
	if err != nil {
		return err
	}
	defer wipeCopies(copies)
	names := make([]string, 0, len(copies))
	for name := range copies {
		names = append(names, name)
	}
	sort.Strings(names)

	conflicts := make(map[string]*CredentialMigrationConflictError)
	for _, name := range names {
		conflict, err := s.migrateOne(ctx, name, copies[name])
		if err != nil {
			return s.withholdReserved(err, name)
		}
		if conflict != nil {
			conflicts[name] = conflict
			s.logger.Warn("credential migration conflict: local copy kept",
				slog.String("name", name),
				slog.String("error", conflict.Error()))
			s.emitAuditOutcome(ctx, "migrate", name, audit.OutcomeFailure, map[string]any{
				"conflict": conflict.Fields(),
			})
			continue
		}
		s.emitAudit(ctx, "migrate", name, nil)
	}
	s.conflicts = conflicts
	s.migrated = true
	if len(conflicts) == 0 && s.onMigrated != nil {
		s.onMigrated()
	}
	return nil
}

// migrateOne settles one name and returns its conflict, if any.
func (s *CredentialService) migrateOne(ctx context.Context, name string, c *legacyCopy) (*CredentialMigrationConflictError, error) {
	if c.settled {
		return nil, s.deleteLegacy(ctx, name, c)
	}
	ours := c.record.claim()
	claim, err := s.loadOrClaim(ctx, name, ours)
	if err != nil {
		return nil, err
	}
	if claim.Digest == ours.Digest && !claim.Complete {
		// The claim that stands afterwards is another one when a live
		// write reached the name before this copy was installed.
		if claim, err = s.writeWinningCopy(ctx, name, c.record, claim); err != nil {
			return nil, err
		}
	}
	// A deletion tombstone settles the copy: it predates the delete, so
	// it is removed and nothing is installed, whatever was stored since.
	if !claim.Deleted && claim.Digest != ours.Digest {
		return &CredentialMigrationConflictError{
			Name:     name,
			Value:    claim.Value != ours.Value,
			Versions: claim.Versions != ours.Versions,
			Policy:   claim.Policy != ours.Policy,
		}, nil
	}
	return nil, s.deleteLegacy(ctx, name, c)
}

// loadOrClaim returns the name's migration claim, writing ours when there is
// none. A replicated record written before any node migrated the name was
// first, so the claim then names that record, complete.
func (s *CredentialService) loadOrClaim(ctx context.Context, name string, ours migrationClaim) (migrationClaim, error) {
	key := MigrationClaimPrefix + name
	claim, ok, err := s.loadClaim(ctx, key)
	if err != nil {
		return migrationClaim{}, err
	}
	if ok {
		return claim, nil
	}
	existing, err := s.loadReplicated(ctx, name)
	if err != nil {
		return migrationClaim{}, err
	}
	want := ours
	if len(existing) > 0 {
		want = existing.claim()
		want.Complete = true
	}
	for _, value := range existing {
		secure.Wipe(value)
	}
	raw, err := json.Marshal(want)
	if err != nil {
		return migrationClaim{}, &OperationError{Op: "encode migration claim", Cause: err}
	}
	won, err := s.store.PutIfAbsent(ctx, key, raw)
	if err != nil {
		return migrationClaim{}, &OperationError{Op: "write migration claim", Cause: err}
	}
	if won {
		return want, nil
	}
	claim, ok, err = s.loadClaim(ctx, key)
	if err != nil {
		return migrationClaim{}, err
	}
	if !ok {
		return migrationClaim{}, &OperationError{Op: "read migration claim", Cause: ErrStoreUnavailable}
	}
	return claim, nil
}

// loadClaim reads and decodes the claim at key. A claim the store could not
// read is an error, not a claim nobody holds. A claim that is present but
// does not decode is ErrCorruptMigrationClaim, naming the credential and
// never the bytes: it is not a claim nobody holds either, so the caller
// never overwrites it, and it is not an outage a retry clears.
func (s *CredentialService) loadClaim(ctx context.Context, key string) (migrationClaim, bool, error) {
	raw, err := s.store.Get(ctx, key)
	if err != nil {
		return migrationClaim{}, false, readFailure("read migration claim", err, nil)
	}
	if len(raw) == 0 {
		return migrationClaim{}, false, nil
	}
	var claim migrationClaim
	if err := json.Unmarshal(raw, &claim); err != nil {
		name := strings.TrimPrefix(key, MigrationClaimPrefix)
		return migrationClaim{}, false, &OperationError{
			Op:    "decode migration claim",
			Cause: fmt.Errorf("%w: %s", ErrCorruptMigrationClaim, name),
		}
	}
	return claim, true, nil
}

// writeWinningCopy installs the winning copy and returns the claim that
// stands afterwards. The copy's records and the completed claim are one
// guarded write, applied only while the claim is still this copy's pending
// one and the name has no replicated record: no value, no metadata and none
// of the copy's own records. A rerun after a crash therefore writes again.
// A value stored meanwhile by a live writer refuses the write and is kept:
// the claim is re-pointed at the live record, whose digest differs, so the
// caller reports the copy as a conflict.
func (s *CredentialService) writeWinningCopy(ctx context.Context, name string, rec credentialRecord, claim migrationClaim) (migrationClaim, error) {
	key := MigrationClaimPrefix + name
	pending, err := json.Marshal(claim)
	if err != nil {
		return migrationClaim{}, &OperationError{Op: "encode migration claim", Cause: err}
	}
	claim.Complete = true
	done, err := json.Marshal(claim)
	if err != nil {
		return migrationClaim{}, &OperationError{Op: "encode migration claim", Cause: err}
	}
	absent := map[string]struct{}{credentialPrefix + name: {}, metaKey(name): {}}
	writes := make([]kvstore.KV, 0, len(rec)+1)
	for k, value := range rec {
		absent[replicatedKey(name, k)] = struct{}{}
		writes = append(writes, kvstore.KV{Key: replicatedKey(name, k), Value: value})
	}
	writes = append(writes, kvstore.KV{Key: key, Value: done})
	// A guard with no value holds only while its key is absent.
	guards := make([]kvstore.Guard, 0, len(absent)+1)
	guards = append(guards, kvstore.Guard{Key: key, Value: pending})
	for k := range absent {
		guards = append(guards, kvstore.Guard{Key: k})
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		return migrationClaim{}, &OperationError{Op: "write migrated record", Cause: err}
	}
	if applied {
		return claim, nil
	}
	existing, err := s.loadReplicated(ctx, name)
	if err != nil {
		return migrationClaim{}, err
	}
	if len(existing) > 0 {
		live := existing.claim()
		live.Complete = true
		for _, value := range existing {
			secure.Wipe(value)
		}
		raw, err := json.Marshal(live)
		if err != nil {
			return migrationClaim{}, &OperationError{Op: "encode migration claim", Cause: err}
		}
		// A failed swap means another node settled the claim first.
		if _, err := s.store.CompareAndSwap(ctx, key, pending, raw); err != nil {
			return migrationClaim{}, &OperationError{Op: "write migration claim", Cause: err}
		}
	}
	claim, ok, err := s.loadClaim(ctx, key)
	if err != nil {
		return migrationClaim{}, err
	}
	if !ok {
		return migrationClaim{}, &OperationError{Op: "read migration claim", Cause: ErrStoreUnavailable}
	}
	if !claim.Complete {
		return migrationClaim{}, &OperationError{Op: "write migrated record", Cause: ErrRotationMetaContended}
	}
	return claim, nil
}

// deletionFence reads the name's migration claim for a delete and returns
// the claim rewritten as a deletion tombstone (Complete and Deleted), or nil
// when there is nothing to rewrite: the claim is already a tombstone, or it
// does not decode. Every delete leaves a tombstone, whether the claim was
// pending, complete or absent. The delete writes it in its own batch,
// guarded on the raw claim it returns: a node whose interrupted install
// left the claim pending then finds it settled when it retries and restores
// nothing, and a node whose pre-upgrade copy differs from the completed
// claim deletes that copy instead of reporting it as a conflict to import,
// so a completed delete is never undone by a legacy copy that predates it.
// A credential stored under the name afterwards is not blocked: a tombstone
// only stops the legacy install.
//
// moveID, when not empty, is stamped on the tombstone, which is then written
// even over an existing one, so the move can tell its own delete applied.
func (s *CredentialService) deletionFence(ctx context.Context, name, moveID string) (raw, fenced []byte, err error) {
	raw, err = s.store.Get(ctx, MigrationClaimPrefix+name)
	if err != nil {
		if rerr := readFailure("read migration claim", err, nil); rerr != nil {
			return nil, nil, rerr
		}
		raw = nil
	}
	var claim migrationClaim
	switch {
	case len(raw) == 0:
		// No claim yet: the delete leaves a tombstone, so a pre-upgrade
		// copy another node migrates later restores nothing.
		raw = nil
		claim = migrationClaim{Complete: true, Deleted: true}
	case json.Unmarshal(raw, &claim) != nil:
		if moveID == "" {
			return raw, nil, nil
		}
		claim = migrationClaim{Complete: true, Deleted: true}
	case claim.Deleted && moveID == "":
		return raw, nil, nil
	default:
		// A pending claim is settled and a completed one tombstoned.
		claim.Complete, claim.Deleted = true, true
	}
	claim.MoveID = moveID
	fenced, err = json.Marshal(claim)
	if err != nil {
		return nil, nil, &OperationError{Op: "encode migration claim", Cause: err}
	}
	return raw, fenced, nil
}

// deleteLegacy deletes this node's old records for name. It writes the
// settled note first and deletes it last, so a run interrupted part-way
// finishes the deletion instead of mistaking what is left for a different
// copy.
func (s *CredentialService) deleteLegacy(ctx context.Context, name string, c *legacyCopy) error {
	note := legacyMigrationNotePrefix + name
	if !c.settled {
		if err := s.legacy.Put(ctx, note, []byte{1}); err != nil {
			return &OperationError{Op: "write migration note", Cause: err}
		}
	}
	// The version records go first and the metadata after them: while a
	// version record is left, the metadata that makes it one of name's is
	// too. The value goes last.
	for k := range c.record {
		if k == "" || k == metaSuffix {
			continue
		}
		if err := s.legacy.Delete(ctx, legacyCredentialPrefix+name+k); err != nil {
			return &OperationError{Op: "delete legacy record", Cause: err}
		}
	}
	if _, ok := c.record[metaSuffix]; ok {
		if err := s.legacy.Delete(ctx, legacyCredentialPrefix+name+metaSuffix); err != nil {
			return &OperationError{Op: "delete legacy record", Cause: err}
		}
	}
	if _, ok := c.record[""]; ok {
		if err := s.legacy.Delete(ctx, legacyCredentialPrefix+name); err != nil {
			return &OperationError{Op: "delete legacy record", Cause: err}
		}
	}
	if err := s.legacy.Delete(ctx, note); err != nil {
		return &OperationError{Op: "delete migration note", Cause: err}
	}
	return nil
}

// loadLegacy reads the legacy store's records, grouped by the name
// splitRecordKey parses from each key. A non-empty only restricts the result
// to that name. A name is held when the listing holds its value, when this
// node's migration note names it (its deletion was interrupted), or when it
// is the name asked for. A key ending in a record suffix after a held name
// is that name's record only when validated metadata accounts for it;
// otherwise it is a credential of its own. Every value read ends in a copy,
// which the caller wipes, or is wiped here.
func (s *CredentialService) loadLegacy(ctx context.Context, only string) (map[string]*legacyCopy, error) {
	keys, err := s.legacy.List(ctx, legacyCredentialPrefix+only)
	if err != nil {
		return nil, &OperationError{Op: "list legacy records", Cause: err}
	}
	notes, err := s.legacy.List(ctx, legacyMigrationNotePrefix+only)
	if err != nil {
		return nil, &OperationError{Op: "list migration notes", Cause: err}
	}
	held := make(map[string]struct{}, len(keys)+len(notes)+1)
	for _, key := range keys {
		held[strings.TrimPrefix(key, legacyCredentialPrefix)] = struct{}{}
	}
	for _, key := range notes {
		held[strings.TrimPrefix(key, legacyMigrationNotePrefix)] = struct{}{}
	}
	if only != "" {
		held[only] = struct{}{}
	}
	values := make(map[string][]byte, len(keys))
	for _, key := range keys {
		rest := strings.TrimPrefix(key, legacyCredentialPrefix)
		value, err := s.legacy.Get(ctx, key)
		if err != nil {
			for _, v := range values {
				secure.Wipe(v)
			}
			// The store's failure can carry the key. Every record of a
			// reserved name starts with the name, so rest is reserved too.
			return nil, s.withholdReserved(&OperationError{Op: "read legacy record", Cause: err}, rest)
		}
		values[rest] = value
	}
	copies := make(map[string]*legacyCopy)
	for rest, value := range values {
		name, suffix := splitRecordKey(rest, held, values)
		if only != "" && name != only {
			secure.Wipe(value)
			continue
		}
		c := copies[name]
		if c == nil {
			c = &legacyCopy{record: credentialRecord{}}
			copies[name] = c
		}
		c.record[suffix] = value
	}
	for _, key := range notes {
		name := strings.TrimPrefix(key, legacyMigrationNotePrefix)
		if only != "" && name != only {
			continue
		}
		c := copies[name]
		if c == nil {
			c = &legacyCopy{record: credentialRecord{}}
			copies[name] = c
		}
		c.settled = true
	}
	return copies, nil
}

// wipeCopies zeroes every record value of the legacy copies. Whoever loaded
// the copies calls it when done with them: they hold the node's plaintext
// values, and the stores keep their own.
func wipeCopies(copies map[string]*legacyCopy) {
	for _, c := range copies {
		for _, value := range c.record {
			secure.Wipe(value)
		}
	}
}

// loadReplicated reads the bound store's records for name, without its
// migration claim.
func (s *CredentialService) loadReplicated(ctx context.Context, name string) (_ credentialRecord, err error) {
	rec := credentialRecord{}
	// rec holds plaintext values as they are read; an unsuccessful exit
	// wipes every one of them before it returns.
	defer func() {
		if err != nil {
			rec.wipe()
		}
	}()
	// The value and the metadata record are keyed by the name itself; a
	// listing by that prefix also returns longer names, which are other
	// credentials.
	for prefix, part := range map[string]string{credentialPrefix: "", MetaKeyPrefix: metaSuffix} {
		keys, err := s.store.List(ctx, prefix+name)
		if err != nil {
			return nil, &OperationError{Op: "list replicated records", Cause: err}
		}
		for _, key := range keys {
			if key != prefix+name {
				continue
			}
			value, err := s.store.Get(ctx, key)
			if err != nil {
				return nil, &OperationError{Op: "read replicated record", Cause: err}
			}
			rec[part] = value
		}
	}
	prefix := VersionKeyPrefix + encodedName(name) + "/"
	keys, err := s.store.List(ctx, prefix)
	if err != nil {
		return nil, &OperationError{Op: "list replicated records", Cause: err}
	}
	for _, key := range keys {
		value, err := s.store.Get(ctx, key)
		if err != nil {
			return nil, &OperationError{Op: "read replicated record", Cause: err}
		}
		rec[versionPrefix+strings.TrimPrefix(key, prefix)] = value
	}
	return rec, nil
}

// wipe zeroes every value r holds.
func (r credentialRecord) wipe() {
	for _, value := range r {
		secure.Wipe(value)
	}
}

// replicatedKey is the bound store's key for the record of name that
// splitRecordKey parsed suffix for: "" is the value, metaSuffix the
// metadata, and versionPrefix+n version n.
func replicatedKey(name, suffix string) string {
	if suffix == metaSuffix {
		return metaKey(name)
	}
	if n, ok := strings.CutPrefix(suffix, versionPrefix); ok {
		if version, ok := canonicalVersion(n); ok {
			return versionKey(name, version)
		}
	}
	return credentialPrefix + name + suffix
}

// splitRecordKey splits a key relative to the legacy prefix into the
// credential name and the record's suffix. The legacy store appended
// metaSuffix or versionPrefix+n to the name, but it also accepted any
// non-blank name, so a key ending that way may be a credential of its own.
// The key is read from its end, and it is a record of <name> only when held,
// the names of the same listing, holds <name> and validated metadata
// accounts for it: a metadata record must decode as metadata, and a version
// record must be a version <name>'s metadata lists. values holds the listed
// values by key. Any other key is the value of the credential the whole key
// names.
func splitRecordKey(rest string, held map[string]struct{}, values map[string][]byte) (name, suffix string) {
	base, ok := strings.CutSuffix(rest, metaSuffix)
	if !ok {
		i := strings.LastIndex(rest, versionPrefix)
		if i < 0 {
			return rest, ""
		}
		// Only the exact decimal form the store wrote names a version:
		// db#v01 is a credential of its own beside db's version 1.
		if _, ok := canonicalVersion(rest[i+len(versionPrefix):]); !ok {
			return rest, ""
		}
		base = rest[:i]
	}
	if _, ok := held[base]; !ok {
		return rest, ""
	}
	// base is a credential's value only when it is not itself a record of
	// a shorter name.
	if _, sub := splitRecordKey(base, held, values); sub != "" {
		return rest, ""
	}
	suffix = rest[len(base):]
	if suffix == metaSuffix {
		if _, ok := legacyMeta(values[rest]); !ok {
			return rest, ""
		}
		return base, suffix
	}
	meta, ok := legacyMeta(values[base+metaSuffix])
	n, _ := canonicalVersion(suffix[len(versionPrefix):])
	if !ok || !slices.ContainsFunc(meta.History, func(e credentialMetaEntry) bool { return e.Version == n }) {
		return rest, ""
	}
	return base, suffix
}

// canonicalVersion parses s as a version number only when s is exactly the
// form strconv.FormatUint writes for it: no sign, no leading zero, no other
// spelling of the same number.
func canonicalVersion(s string) (uint64, bool) {
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil || strconv.FormatUint(v, 10) != s {
		return 0, false
	}
	return v, true
}

// legacyMeta decodes raw as a credential's metadata record. It is one only
// when it decodes strictly, with no unknown field, and says something: a
// version, a history entry or a policy. Anything else under a metadata key
// is a credential's own value.
func legacyMeta(raw []byte) (*credentialMeta, bool) {
	var meta credentialMeta
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&meta); err != nil {
		return nil, false
	}
	// The whole value must be the one metadata document: trailing data
	// (another JSON value or bytes that are not JSON) makes it a credential.
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, false
	}
	if meta.CurrentVersion == 0 && len(meta.History) == 0 && meta.Policy == nil {
		return nil, false
	}
	return &meta, true
}

// ListMigrationConflicts returns the unresolved migration conflicts on this
// node, sorted by name. It first finishes a migration that has not run or
// did not finish.
func (s *CredentialService) ListMigrationConflicts(ctx context.Context) ([]CredentialMigrationConflictError, error) {
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer s.admitMu.RUnlock()
	if err := s.ensureLayoutMoved(ctx); err != nil {
		return nil, s.withholdLayoutConflict(err)
	}
	if err := s.migrateMu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer s.migrateMu.Unlock()
	mctx, cancel := s.migrationContext(ctx)
	defer cancel()
	if err := s.migrateLocked(mctx); err != nil {
		return nil, err
	}
	out := make([]CredentialMigrationConflictError, 0, len(s.conflicts))
	for _, c := range s.conflicts {
		out = append(out, *c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// migrationResolvers dispatches a MigrationResolution.
var migrationResolvers = map[MigrationResolution]func(*CredentialService, context.Context, string, *legacyCopy) (map[string]any, error){
	MigrationImport:  (*CredentialService).importLegacy,
	MigrationDiscard: (*CredentialService).discardLegacy,
}

// ResolveMigrationConflict settles the named conflict: MigrationImport
// writes the kept copy's current value as a new version of the replicated
// record, retaining the version it replaces, and MigrationDiscard drops the
// kept copy. Either way the kept copy's old records are then deleted, and
// the resolution is audited with the versions it did not carry over.
func (s *CredentialService) ResolveMigrationConflict(ctx context.Context, name string, how MigrationResolution) error {
	if err := validateName(name); err != nil {
		return err
	}
	resolve, ok := migrationResolvers[how]
	if !ok {
		return ErrInvalidMigrationResolution
	}
	// Resolution reads the destination's records: a move still pending
	// would leave the source's import marker unseen and re-import the
	// legacy copy it settled.
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return err
	}
	defer s.admitMu.RUnlock()
	if err := s.ensureLayoutMoved(ctx); err != nil {
		return err
	}
	if err := s.migrateMu.LockContext(ctx); err != nil {
		return err
	}
	defer s.migrateMu.Unlock()
	mctx, cancel := s.migrationContext(ctx)
	defer cancel()
	if err := s.migrateLocked(mctx); err != nil {
		return err
	}
	if _, ok := s.conflicts[name]; !ok {
		return ErrMigrationConflictNotFound
	}
	copies, err := s.loadLegacy(mctx, name)
	if err != nil {
		return err
	}
	defer wipeCopies(copies)
	c := copies[name]
	if c == nil {
		delete(s.conflicts, name)
		return ErrMigrationConflictNotFound
	}
	// A settled copy was resolved by an earlier call whose deletion was
	// interrupted, and what is left of it is not the copy that was decided
	// on: only the deletion runs again.
	attrs := map[string]any{"already_resolved": true}
	if !c.settled {
		if attrs, err = resolve(s, mctx, name, c); err != nil {
			return err
		}
	}
	if err := s.deleteLegacy(mctx, name, c); err != nil {
		return err
	}
	delete(s.conflicts, name)
	attrs["resolution"] = string(how)
	attrs["dropped_records"] = droppedRecords(c.record, how == MigrationImport)
	s.emitAudit(ctx, "migrate_resolve", name, attrs)
	return nil
}

// errAlreadyImported is rotateBarrier's refusal of an import whose digest the
// credential's metadata already records. It never leaves the package:
// importLegacy reports it as a copy already imported.
var errAlreadyImported = errors.New("credentials: legacy copy already imported")

// importLegacy writes the kept copy's current value as a new version.
func (s *CredentialService) importLegacy(ctx context.Context, name string, c *legacyCopy) (map[string]any, error) {
	value, ok := c.record[""]
	if !ok || len(value) == 0 {
		return nil, ErrCredentialNotFound
	}
	digest := c.record.claim().Digest
	done, err := s.getOptional(ctx, importKey(name, digest))
	if err != nil {
		return nil, &OperationError{Op: "read migration import", Cause: err}
	}
	if done != nil {
		// An earlier resolve committed this copy and failed deleting it.
		// The credential may have been rotated, deleted or replaced since,
		// so nothing is imported or replaced; only the deletion is left.
		return map[string]any{"already_imported": true}, nil
	}
	imported := bytes.Clone(value)
	// The rotation copies what it stores, so this buffer is wiped whatever
	// the outcome: written, already imported or failed.
	defer secure.Wipe(imported)
	res, err := s.rotateBarrier(ctx, name, RotateOptions{
		NewValue:       imported,
		retainPrevious: true,
		importDigest:   digest,
	})
	if errors.Is(err, errAlreadyImported) {
		// Another service derived over the same stores committed this copy
		// between the check above and the write. Nothing was written.
		return map[string]any{"already_imported": true}, nil
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"previous_version": res.PreviousVersion,
		"new_version":      res.NewVersion,
	}, nil
}

// discardLegacy keeps the replicated record as it is.
func (s *CredentialService) discardLegacy(context.Context, string, *legacyCopy) (map[string]any, error) {
	return map[string]any{}, nil
}

// droppedRecords lists the suffixes of the kept copy's records a resolution
// does not carry into the replicated record ("current" for the value): all
// of them, but for the current value when it was imported.
func droppedRecords(rec credentialRecord, imported bool) []string {
	out := make([]string, 0, len(rec))
	for k := range rec {
		if k == "" {
			if imported {
				continue
			}
			k = "current"
		}
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
