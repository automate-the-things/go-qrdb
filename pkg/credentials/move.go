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
// guarded on what was copied. Any failure leaves the source as it was: a
// failed target write writes nothing, and a source that still holds its
// copy after a failed delete has the target copy withdrawn, guarded on
// every record the move wrote, so a write to the target since the move is
// never removed. A source delete whose outcome is unknown is settled by
// reading the source again: once the source holds no copy, the target copy
// is the only one and is kept. After a move the source holds no copy, and
// exactly one audit record ("move") is written, by this service.
//
// A retention cleanup a completed scheduled rotation left pending is run
// first, so the target receives the history the policy keeps. A credential
// whose current version was destroyed moves with its surviving versions,
// and its current value stays absent at the target.
//
// A release-on-evidence credential is refused by a provider-plaintext
// target with *ReleaseOnEvidenceCustodyError; a target that already holds
// the name returns ErrMoveTargetExists; a credential with a scheduled
// rotation in progress returns ErrRotationMetaContended. Both services use
// the barrier strategy and different backends.
func (s *CredentialService) MoveCredential(ctx context.Context, name string, to *CredentialService) error {
	if err := validateName(name); err != nil {
		return err
	}
	if to == nil {
		return &InvalidBackendError{Reason: "no move target"}
	}
	from, dst := s.backend.Descriptor(), to.backend.Descriptor()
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
	rawOut, err := json.Marshal(&out)
	if err != nil {
		return &OperationError{Op: "move credential: encode meta", Cause: err}
	}
	writes = append(writes, kvstore.KV{Key: metaKey(name), Value: rawOut})
	applied, err := to.store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		return &OperationError{Op: "move credential: write target", Cause: err}
	}
	if !applied {
		return ErrMoveTargetExists
	}

	err = s.deleteBarrierAllIf(ctx, name, func(m, v []byte) error {
		if !bytes.Equal(m, rawMeta) || !bytes.Equal(v, value) {
			return ErrMoveSourceChanged
		}
		return nil
	})
	if err != nil {
		gone, rerr := s.sourceGone(ctx, name)
		switch {
		case rerr != nil:
			// The source cannot be read: it may hold no copy, so the
			// target copy stays.
			return errors.Join(err, rerr)
		case gone:
			// The delete committed though it reported an error, or the
			// source was deleted since: the target copy is the only one.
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

// sourceGone reports whether this service's store holds neither a record
// nor a current value for name.
func (s *CredentialService) sourceGone(ctx context.Context, name string) (bool, error) {
	rawMeta, err := s.getOptional(ctx, metaKey(name))
	if err != nil {
		return false, &OperationError{Op: "move credential: read source", Cause: err}
	}
	value, err := s.getOptional(ctx, credentialPrefix+name)
	if err != nil {
		return false, &OperationError{Op: "move credential: read source", Cause: err}
	}
	gone := rawMeta == nil && value == nil
	secure.Wipe(value)
	return gone, nil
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
