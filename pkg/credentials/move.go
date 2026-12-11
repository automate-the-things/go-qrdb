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
// failed target write writes nothing, and a source that changed or failed
// its delete has the target copy withdrawn. After a move the source holds
// no copy, and exactly one audit record ("move") is written, by this
// service.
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

	meta, rawMeta, err := s.readBarrierMeta(ctx, name)
	if err != nil {
		return err
	}
	value, err := s.getOptional(ctx, credentialPrefix+name)
	if err != nil {
		return &OperationError{Op: "move credential: read current", Cause: err}
	}
	if value == nil {
		return ErrCredentialNotFound
	}
	held := [][]byte{value}
	defer func() {
		for _, b := range held {
			secure.Wipe(b)
		}
	}()
	if meta.Claim != nil || meta.Staged != 0 || meta.RotationOp != "" {
		return &OperationError{Op: "move credential", Cause: ErrRotationMetaContended}
	}
	if err := refuseReleaseOnEvidence(name, meta.Release, dst); err != nil {
		return err
	}

	out := *meta
	out.History, out.Claim, out.PendingCleanup = nil, nil, ""
	out.Custody = dst.Custody
	writes := []kvstore.KV{{Key: credentialPrefix + name, Value: value}}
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
		if werr := to.withdrawMoved(ctx, metaKey(name), rawOut, writes); werr != nil {
			return errors.Join(err, werr)
		}
		return err
	}

	s.emitAudit(ctx, "move", name, map[string]any{
		"to_backend": dst.Name,
		"to_custody": string(dst.Custody),
		"versions":   len(out.History) + 1,
	})
	return nil
}

// withdrawMoved removes the copy a failed move wrote to this service's
// store, guarded on the metadata the move wrote, so a later write to the
// target is never removed.
func (s *CredentialService) withdrawMoved(ctx context.Context, metaK string, rawMeta []byte, written []kvstore.KV) error {
	deletes := make([]kvstore.KV, 0, len(written))
	for _, w := range written {
		deletes = append(deletes, kvstore.KV{Key: w.Key, Delete: true})
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: metaK, Value: rawMeta}}, deletes)
	if err != nil {
		return &OperationError{Op: "move credential: withdraw target copy", Cause: err}
	}
	if !applied {
		return &OperationError{Op: "move credential: withdraw target copy", Cause: ErrMoveSourceChanged}
	}
	return nil
}
