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
	"encoding/json"
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// MoveCredential moves the credential name, with every version, its
// rotation and release policies, from this service's backend to the
// backend of to, as one audited operation. Every version is written to the
// target in one batch, recorded with the target backend's custody class;
// then the credential is removed from this service's store in one batch
// guarded on what was copied. Every move has a unique move ID, written in
// the target's metadata and in the source's deletion tombstone. Any failure
// leaves the source as it was: a failed target write writes nothing, and a
// failed source delete has the target copy withdrawn, guarded on every
// record the move wrote, so a write to the target since the move is never
// removed. A source delete whose outcome is unknown is settled by the move
// ID: a tombstone carrying it means the delete applied, and the target copy
// is kept even if a credential was stored under the name since; any other
// state withdraws the target copy, so of two moves of one credential only
// the one whose delete applied keeps its copy. A target write whose outcome
// was lost is recognised by a retry: a target copy written by a move
// (it carries a move ID) that equals what the retry would write is its own,
// and the move finishes from it. After a move the source holds no copy, and
// exactly one audit record ("move") is written, by this service.
//
// A retention cleanup a completed scheduled rotation left pending is run
// first, so the target receives the history the policy keeps. A credential
// whose current version was destroyed moves with its surviving versions,
// and its current value stays absent at the target.
//
// A release-on-evidence credential is refused by a target whose custody
// class is not platform (provider-plaintext or provider-envelope) with
// *ReleaseOnEvidenceCustodyError, and nothing is moved; a target that already holds
// the name returns ErrMoveTargetExists; a credential with a scheduled
// rotation in progress returns ErrRotationMetaContended. Both services use
// the barrier strategy and different backends, and serve the same tenant:
// a target of another tenant is refused with *InvalidBackendError before
// any store is read or written.
func (s *CredentialService) MoveCredential(ctx context.Context, name string, to *CredentialService) error {
	if err := validateName(name); err != nil {
		return err
	}
	if to == nil {
		return &InvalidBackendError{Reason: "no move target"}
	}
	from, dst := s.backend.Descriptor(), to.backend.Descriptor()
	if s.tenantID() != to.tenantID() {
		return &InvalidBackendError{Name: dst.Name, Reason: "the move target serves another tenant"}
	}
	if s.strategy != StrategyBarrier || to.strategy != StrategyBarrier {
		return &InvalidBackendError{Name: dst.Name, Reason: "a move needs the barrier strategy on both sides"}
	}
	if to == s || from.Name == dst.Name {
		return &InvalidBackendError{Name: dst.Name, Reason: "the move target is the source backend"}
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	releaseTo, err := to.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer releaseTo()

	meta, rawMeta, err := s.settledMoveMeta(ctx, name)
	if err != nil {
		return err
	}
	value, err := s.getOptional(ctx, credentialPrefix+name)
	if err != nil {
		return &OperationError{Op: "move credential: read current", Cause: err}
	}
	held := [][]byte{value}
	defer func() {
		for _, b := range held {
			secure.Wipe(b)
		}
	}()
	if value == nil && !meta.currentDestroyed(rawMeta) {
		return ErrCredentialNotFound
	}
	if meta.Claim != nil || meta.Staged != 0 || meta.RotationOp != "" || meta.PendingCleanup != "" {
		return &OperationError{Op: "move credential", Cause: ErrRotationMetaContended}
	}
	if err := refuseReleaseOnEvidence(name, meta.Release, dst); err != nil {
		return err
	}

	out := *meta
	out.History, out.Claim = nil, nil
	out.Custody = dst.Custody
	var writes []kvstore.KV
	if value != nil {
		writes = append(writes, kvstore.KV{Key: credentialPrefix + name, Value: value})
	}
	guards := []kvstore.Guard{{Key: metaKey(name)}, {Key: credentialPrefix + name}}
	for _, h := range meta.History {
		v, err := s.getOptional(ctx, versionKey(name, h.Version))
		if err != nil {
			return &OperationError{Op: "move credential: read version " + strconv.FormatUint(h.Version, 10), Cause: err}
		}
		if v == nil {
			continue
		}
		held = append(held, v)
		h.Custody = dst.Custody
		out.History = append(out.History, h)
		writes = append(writes, kvstore.KV{Key: versionKey(name, h.Version), Value: v})
		guards = append(guards, kvstore.Guard{Key: versionKey(name, h.Version)})
	}
	moveID, err := newLayoutID()
	if err != nil {
		return &OperationError{Op: "move credential: generate move id", Cause: err}
	}
	out.MoveID = moveID
	rawOut, err := json.Marshal(&out)
	if err != nil {
		return &OperationError{Op: "move credential: encode meta", Cause: err}
	}
	writes = append(writes, kvstore.KV{Key: metaKey(name), Value: rawOut})
	applied, err := to.store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !applied {
		// The batch may have applied with its acknowledgement lost, now
		// or on an earlier attempt of this move: a target copy a move
		// wrote that equals this one is this move's own.
		ownID, ownMeta, own, rerr := to.ownMovedCopy(ctx, name, &out, value == nil, writes)
		switch {
		case rerr != nil:
			return &OperationError{Op: "move credential: write target", Cause: errors.Join(err, rerr)}
		case own:
			moveID = ownID
			writes[len(writes)-1].Value = ownMeta
		case err != nil:
			return &OperationError{Op: "move credential: write target", Cause: err}
		default:
			return ErrMoveTargetExists
		}
	}

	err = s.deleteBarrierAllIf(ctx, name, moveID, func(m, v []byte) error {
		if !bytes.Equal(m, rawMeta) || !bytes.Equal(v, value) {
			return ErrMoveSourceChanged
		}
		return nil
	})
	if err != nil {
		ours, rerr := s.sourceDeletedBy(ctx, name, moveID)
		switch {
		case rerr != nil:
			// The tombstone cannot be read: the delete may have
			// applied, so the target copy stays.
			return errors.Join(err, rerr)
		case ours:
			// The delete applied though it reported an error: the
			// target copy is the only one, whatever was stored under
			// the name since.
		default:
			if werr := to.withdrawMoved(ctx, value == nil, name, writes); werr != nil {
				return errors.Join(err, werr)
			}
			return err
		}
	}

	versions := len(out.History)
	if value != nil {
		versions++
	}
	s.emitAudit(ctx, "move", name, map[string]any{
		"to_backend": dst.Name,
		"to_custody": string(dst.Custody),
		"versions":   versions,
	})
	return nil
}

// settledMoveMeta reads name's metadata for a move, first running a
// retention cleanup a completed scheduled rotation left pending, so the
// move copies the history the policy keeps.
func (s *CredentialService) settledMoveMeta(ctx context.Context, name string) (*credentialMeta, []byte, error) {
	meta, rawMeta, err := s.readBarrierMeta(ctx, name)
	if err != nil || meta.PendingCleanup == "" || meta.Claim != nil {
		return meta, rawMeta, err
	}
	if err := s.boundedCleanup(ctx, name, meta.PendingCleanup); err != nil {
		return nil, nil, &OperationError{Op: "move credential: finish rotation cleanup", Cause: err}
	}
	return s.readBarrierMeta(ctx, name)
}

// currentDestroyed reports whether the record is a real one whose current
// version was destroyed, so its current value is absent by design.
func (m *credentialMeta) currentDestroyed(rawMeta []byte) bool {
	return rawMeta != nil && m.CurrentVersion != 0 && m.destroyed(m.CurrentVersion)
}

// sourceDeletedBy reports whether name's deletion tombstone in this
// service's store was written by the move moveID, so its source delete
// applied.
func (s *CredentialService) sourceDeletedBy(ctx context.Context, name, moveID string) (bool, error) {
	raw, err := s.getOptional(ctx, MigrationClaimPrefix+name)
	if err != nil {
		return false, &OperationError{Op: "move credential: read source tombstone", Cause: err}
	}
	var claim migrationClaim
	if len(raw) == 0 || json.Unmarshal(raw, &claim) != nil {
		return false, nil
	}
	return claim.Deleted && claim.MoveID == moveID, nil
}

// ownMovedCopy reports whether this service's store holds a copy of name a
// move wrote (its metadata carries a move ID) that is exactly out and the
// values of written, with no current value when noCurrent: the copy an
// earlier attempt of the same move wrote, whose acknowledgement was lost.
// It returns that copy's move ID and raw metadata.
func (s *CredentialService) ownMovedCopy(ctx context.Context, name string, out *credentialMeta, noCurrent bool,
	written []kvstore.KV) (string, []byte, bool, error) {
	rawMeta, err := s.getOptional(ctx, metaKey(name))
	if err != nil || rawMeta == nil {
		return "", nil, false, err
	}
	var held credentialMeta
	if json.Unmarshal(rawMeta, &held) != nil || held.MoveID == "" {
		return "", nil, false, nil
	}
	want := *out
	want.MoveID = held.MoveID
	rawWant, err := json.Marshal(&want)
	if err != nil {
		return "", nil, false, err
	}
	if !bytes.Equal(rawWant, rawMeta) {
		return "", nil, false, nil
	}
	keys := make([]kvstore.KV, 0, len(written)+1)
	for _, w := range written {
		if w.Key != metaKey(name) {
			keys = append(keys, w)
		}
	}
	if noCurrent {
		keys = append(keys, kvstore.KV{Key: credentialPrefix + name})
	}
	for _, w := range keys {
		v, err := s.getOptional(ctx, w.Key)
		if err != nil {
			return "", nil, false, err
		}
		same := (v == nil) == (w.Value == nil) && bytes.Equal(v, w.Value)
		secure.Wipe(v)
		if !same {
			return "", nil, false, nil
		}
	}
	return held.MoveID, rawMeta, true, nil
}

// withdrawMoved removes the copy a failed move wrote to this service's
// store, in one batch guarded on every record the move wrote, and on the
// current value staying absent when the move wrote none: a later write to
// the target, of the value or of the metadata, is never removed.
func (s *CredentialService) withdrawMoved(ctx context.Context, noCurrent bool, name string, written []kvstore.KV) error {
	deletes := make([]kvstore.KV, 0, len(written))
	guards := make([]kvstore.Guard, 0, len(written)+1)
	for _, w := range written {
		deletes = append(deletes, kvstore.KV{Key: w.Key, Delete: true})
		guards = append(guards, kvstore.Guard{Key: w.Key, Value: w.Value})
	}
	if noCurrent {
		guards = append(guards, kvstore.Guard{Key: credentialPrefix + name})
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx, guards, deletes)
	if err != nil {
		return &OperationError{Op: "move credential: withdraw target copy", Cause: err}
	}
	if !applied {
		return &OperationError{Op: "move credential: withdraw target copy", Cause: ErrMoveSourceChanged}
	}
	return nil
}
