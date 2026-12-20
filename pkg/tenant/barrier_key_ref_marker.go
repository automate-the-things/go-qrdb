// Copyright (c) 2026 Jeremy Hahn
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

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// ---------------------------------------------------------------------------
// The key-reference marker (plan 2574 slice 1).
//
// A barrier's key reference lives only in its init statement, so a barrier
// whose statement is lost would, after a restart, read as a statementless
// barrier with no reference and fall back to the statementless path. The
// marker records, outside the statement, that the barrier was keyed under a
// reference: it is written in this node's own system store (the registry's
// system barrier, node-local and never replicated, docs/plans/2574.md slice
// 1), only once the book holds no statement with other terms, before the owner's
// statement is claimed (claimInit) and before this node keys a barrier from
// a claimed statement (TenantBarrierSelfInit); a barrier keyed before
// markers existed is marked by its first unseal through a provider
// (unsealBarrier). Only the tenant's retirement (reconcileRetired) removes
// it. Every resolve of the barrier reads it first, and a marker the stored
// statement does not match keeps the barrier sealed. A marker an init wrote
// is removed again only once the book shows its claim rejected, so a
// rejected init binds the tenant to nothing.
// ---------------------------------------------------------------------------

// barrierKeyRefMarkerPrefix is the key prefix of the key-reference markers.
// Like tombstonePrefix it is a SIBLING of metadataPrefix, so ListTenants'
// "__sys:tenants/" scan never returns a marker, and it lives under "__sys:"
// so user-facing KV list and scan never see one.
const barrierKeyRefMarkerPrefix = "__sys:tenants-barrier-key-ref/"

// The status outcomes a key-reference marker reports in place of a provider
// outcome (BarrierKeyProviderStatus.Outcome): the barrier stays sealed
// without the provider being asked.
const (
	// keyRefStatementMissing: the marker names a reference the stored init
	// statement does not (or there is no stored statement).
	keyRefStatementMissing = "statement-missing"
	// keyRefMarkerUnreadable: the marker cannot be read or decoded.
	keyRefMarkerUnreadable = "marker-unreadable"
)

// errKeyRefMarkerUndecodable is a marker record that is present but does not
// decode to a strategy and a reference.
var errKeyRefMarkerUndecodable = errors.New("tenant: barrier key-reference marker cannot be decoded")

// barrierKeyRefMarker is the marker's record: the strategy and the key
// reference the barrier was keyed under.
type barrierKeyRefMarker struct {
	StrategyID seal.StrategyID `json:"strategy_id"`
	KeyRef     string          `json:"key_ref"`
}

func barrierKeyRefMarkerKey(tenantID string) string {
	return barrierKeyRefMarkerPrefix + tenantID
}

// keyRefMarker reads tenantID's marker. found is false when there is none. A
// record that cannot be read or decoded is an error: the caller keeps the
// barrier sealed.
func (s *TenantService) keyRefMarker(ctx context.Context, tenantID string) (marker barrierKeyRefMarker, found bool, err error) {
	data, err := s.keyRefMarkers.Get(ctx, barrierKeyRefMarkerKey(tenantID))
	switch {
	case isAbsent(err):
		return barrierKeyRefMarker{}, false, nil
	case err != nil:
		return barrierKeyRefMarker{}, false,
			&BarrierError{TenantID: tenantID, Op: "key-ref marker", Err: newStoreError("key-ref-marker-get", err)}
	}
	if err := json.Unmarshal(data, &marker); err != nil || marker.StrategyID == "" || marker.KeyRef == "" {
		return barrierKeyRefMarker{}, false,
			&BarrierError{TenantID: tenantID, Op: "key-ref marker", Err: errKeyRefMarkerUndecodable}
	}
	return marker, true, nil
}

// markKeyRef is an init's marker step, taken before anything is claimed or
// keyed. A marker already present must name strategyID and keyRef: one left
// by an init that never claimed its statement binds every later init of the
// tenant to the same terms, and any other is refused as a statement with
// other terms is. With no marker, a nonempty keyRef is written; a failed
// write refuses the init. wrote reports whether this call wrote the marker.
func (s *TenantService) markKeyRef(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string) (wrote bool, err error) {
	marker, found, err := s.keyRefMarker(ctx, tenantID)
	switch {
	case err != nil:
		return false, err
	case found && (marker.StrategyID != strategyID || marker.KeyRef != keyRef):
		return false, &BarrierError{TenantID: tenantID, Op: "init statement", Err: seal.ErrAlreadyInitialized}
	case found, keyRef == "":
		return false, nil
	}
	data, err := json.Marshal(barrierKeyRefMarker{StrategyID: strategyID, KeyRef: keyRef})
	if err != nil {
		return false, &BarrierError{TenantID: tenantID, Op: "key-ref marker", Err: err}
	}
	if err := s.keyRefMarkers.Put(ctx, barrierKeyRefMarkerKey(tenantID), data); err != nil {
		return false, &BarrierError{TenantID: tenantID, Op: "key-ref marker", Err: newStoreError("key-ref-marker-put", err)}
	}
	return true, nil
}

// matchKeyRefMarker is resolveStrategy's check: a request whose strategy or
// reference differs from tenantID's marker is *InitStatementMissingError,
// and a marker that cannot be read refuses it too. No marker passes.
func (s *TenantService) matchKeyRefMarker(ctx context.Context, tenantID string, strategyID seal.StrategyID, keyRef string) error {
	marker, found, err := s.keyRefMarker(ctx, tenantID)
	switch {
	case err != nil:
		return err
	case found && (marker.StrategyID != strategyID || marker.KeyRef != keyRef):
		return &InitStatementMissingError{TenantID: tenantID}
	}
	return nil
}

// requireMarkedStatement is the check of every resolve of a keyed barrier
// (unsealBarrier, TenantBarrierSelfInit): with a marker, the stored init
// statement must exist and name the marker's strategy and reference, or the
// barrier stays sealed with *InitStatementMissingError. A marker that cannot
// be read keeps it sealed as well. No marker passes.
func (s *TenantService) requireMarkedStatement(ctx context.Context, tenantID string) error {
	marker, found, err := s.keyRefMarker(ctx, tenantID)
	if err != nil || !found {
		return err
	}
	_, _, err = s.markedStatement(ctx, tenantID, marker)
	return err
}

// markedStatement reads tenantID's stored statement once, for a caller that
// has read its marker: terms and stored are that one read, and the error is
// *InitStatementMissingError when the statement is missing or names other
// terms than marker. A caller that dispatches on the statement dispatches on
// these terms, never on a second read the marker did not validate.
func (s *TenantService) markedStatement(ctx context.Context, tenantID string, marker barrierKeyRefMarker) (terms BarrierInitTerms, stored bool, err error) {
	if s.initBook == nil {
		return BarrierInitTerms{}, false, &InitStatementMissingError{TenantID: tenantID}
	}
	terms, stored, err = s.initBook.TenantInit(ctx, tenantID)
	switch {
	case err != nil:
		return BarrierInitTerms{}, false, &BarrierError{TenantID: tenantID, Op: "init statement", Err: err}
	case !stored || terms.StrategyID != marker.StrategyID || terms.KeyRef != marker.KeyRef:
		return terms, stored, &InitStatementMissingError{TenantID: tenantID}
	}
	return terms, stored, nil
}

// unmarkRejected removes the marker an init wrote for a statement the claim
// then refused, and returns the refusal: a rejected init binds the tenant to
// nothing. A removal that fails is logged; the marker then binds the next init
// of the tenant to the same terms, as one a crash left does.
func (s *TenantService) unmarkRejected(ctx context.Context, tenantID string, refusal error) error {
	if err := s.removeKeyRefMarker(ctx, tenantID); err != nil {
		s.logger.Warn("tenant barrier key-reference marker of a rejected init not removed",
			slog.String("tenant_id", tenantID), slog.Any("error", err))
	}
	return refusal
}

// removeKeyRefMarker deletes tenantID's marker; an absent marker is removed.
// It reads the marker first and deletes only one that is present, so a pass
// over tenants that have none writes nothing; a read that fails is returned.
func (s *TenantService) removeKeyRefMarker(ctx context.Context, tenantID string) error {
	key := barrierKeyRefMarkerKey(tenantID)
	if _, err := s.keyRefMarkers.Get(ctx, key); err != nil {
		if isAbsent(err) {
			return nil
		}
		return newStoreError("key-ref-marker-get", err)
	}
	if err := s.keyRefMarkers.Delete(ctx, key); err != nil && !isAbsent(err) {
		return newStoreError("key-ref-marker-delete", err)
	}
	return nil
}

// keyRefMarkerStatus is what status reports for a marked barrier: decided is
// false with no marker, and the record is then reported as keyProviderStatus
// decides. With one, the status is keyRefMarkerUnreadable, or
// keyRefStatementMissing when the stored statement does not match the
// marker, with the custody and time of the last provider attempt if one is
// recorded; nil (and decided) while the statement cannot be read or
// verified, as no cached outcome is confirmed by it, and nil with a matching
// statement, which keyProviderStatus then compares with the record.
func (s *TenantService) keyRefMarkerStatus(ctx context.Context, tenantID string) (status *BarrierKeyProviderStatus, decided bool) {
	marker, found, err := s.keyRefMarker(ctx, tenantID)
	var outcome string
	switch {
	case err != nil:
		outcome = keyRefMarkerUnreadable
	case !found:
		return nil, false
	default:
		_, _, err = s.markedStatement(ctx, tenantID, marker)
		var missing *InitStatementMissingError
		switch {
		case err == nil:
			return nil, false
		case errors.As(err, &missing):
			outcome = keyRefStatementMissing
		default:
			return nil, true
		}
	}
	// Reading the marker asks no provider: the last attempt's time and
	// custody are reported as recorded, and none when there was none.
	st := BarrierKeyProviderStatus{Outcome: outcome}
	if rec, ok := s.keyAttempts.record(tenantID); ok {
		st.Custody, st.AttemptedAt = rec.status.Custody, rec.status.AttemptedAt
	}
	return &st, true
}
