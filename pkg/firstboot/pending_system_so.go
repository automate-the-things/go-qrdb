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

package firstboot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// PendingSystemSOKey is the record carrying the system SO the ceremony
// issued (ceremony.CeremonyService.LastIssuedSystemSO) to first boot, in
// the same replicated store and namespace as PendingAdminCertKey. The
// ceremony may run on a node that does not run first boot, so the SO
// crosses nodes here: its username, its certificate and chain, and its
// PIN as the auth.HashSOPIN record -- never the PIN.
//
// Composers write it BEFORE the pending admin certificate: both records
// live on one Raft shard, so a replica that sees the admin's record sees
// the SO's too, and first boot's wait for the admin covers the SO.
//
// Its raw key ("system/" + PendingSystemSOKey) is hard-confined on the
// embedded transport (pkg/service's hardConfinedWholePrefixes): an embedded
// caller can neither read, forge, replace nor delete it, while first boot
// reaches it through the node's raw store.
const PendingSystemSOKey = "pending-system-so"

// pendingSystemSO is the record's JSON form.
type pendingSystemSO struct {
	Username  string `json:"username"`
	CertPEM   []byte `json:"cert_pem"`
	ChainPEM  []byte `json:"chain_pem,omitempty"`
	PoolPEM   []byte `json:"pool_pem,omitempty"`
	PINRecord string `json:"pin_record"`
}

// WriteIssuedSystemSOIfAny records the system SO this node's ceremony
// issued, if it issued one. Like WriteIssuedAdminCertIfAny it is
// create-if-absent (the first ceremony's SO wins; a later one is not an
// error), proposes nothing when the record is already there, and waits
// out a leadership change for as long as transient says the error is one.
func WriteIssuedSystemSOIfAny(ctx context.Context, core *ceremony.CeremonyService, store PendingAdminCertStore, transient func(error) bool) error {
	if core == nil || store == nil {
		return nil
	}
	// The replicated store's record is read first: once it holds the SO
	// (or the consumed marker) the barrier's copy is never read. That copy
	// is sealed under the barrier key of the boot that issued it, which an
	// encryption migration replaces, so reading it on a later restart
	// fails to decrypt although the replicated record already settles it.
	recorded, err := readPendingSystemSO(ctx, store)
	if err != nil {
		return err
	}
	if bytes.Equal(recorded, pendingAdminCertConsumedMarker) {
		// First boot consumed it on an earlier start: the barrier's copy
		// has served its purpose.
		return core.ForgetPendingSystemSO(ctx)
	}
	if len(recorded) > 0 {
		return nil
	}
	so, err := core.PendingSystemSO(ctx)
	if err != nil || so == nil {
		return err
	}
	record, err := json.Marshal(pendingSystemSO{
		Username: so.Username, CertPEM: so.CertPEM, ChainPEM: so.ChainPEM, PoolPEM: so.PoolPEM, PINRecord: so.PINRecord,
	})
	if err != nil {
		return &PendingAdminCertStoreError{Op: "encode system SO", Cause: err}
	}
	return writeSettled(ctx, transient, func() error {
		if _, err := store.PutIfAbsent(ctx, PendingSystemSOKey, record); err != nil {
			return &PendingAdminCertStoreError{Op: "write system SO", Cause: err}
		}
		return nil
	})
}

// PendingSystemSO returns the system SO the ceremony recorded, as the
// SOConfig first boot enrols, or nil when there is no record or it is
// consumed. A store that cannot read it now, or a record that does not
// decode, is a fault (a *PendingAdminCertStoreError), not an absence.
func PendingSystemSO(ctx context.Context, store PendingAdminCertStore) (*SOConfig, error) {
	if store == nil {
		return nil, nil
	}
	raw, err := readPendingSystemSO(ctx, store)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || bytes.Equal(raw, pendingAdminCertConsumedMarker) {
		return nil, nil
	}
	var rec pendingSystemSO
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, &PendingAdminCertStoreError{Op: "decode system SO", Cause: err}
	}
	return &SOConfig{Username: rec.Username, CertPEM: rec.CertPEM, ChainPEM: rec.ChainPEM, PoolPEM: rec.PoolPEM, PINRecord: rec.PINRecord}, nil
}

// SystemSOConsumed reports whether the pending system SO record is
// consumed: an earlier first boot enrolled the SO it named. A store that cannot read it now reports false.
func SystemSOConsumed(ctx context.Context, store PendingAdminCertStore) bool {
	if store == nil {
		return false
	}
	raw, err := store.Get(ctx, PendingSystemSOKey)
	return err == nil && bytes.Equal(raw, pendingAdminCertConsumedMarker)
}

// ClearPendingSystemSO marks the pending system SO consumed once first
// boot has enrolled it, as ClearPendingAdminCert does the admin's.
func ClearPendingSystemSO(ctx context.Context, store PendingAdminCertStore) error {
	if store == nil {
		return nil
	}
	raw, err := readPendingSystemSO(ctx, store)
	if err != nil {
		return err
	}
	if len(raw) == 0 || bytes.Equal(raw, pendingAdminCertConsumedMarker) {
		return nil
	}
	if err := store.Put(ctx, PendingSystemSOKey, pendingAdminCertConsumedMarker); err != nil {
		return &PendingAdminCertStoreError{Op: "clear system SO", Cause: err}
	}
	return nil
}

// SOPINChecker reports whether a tenant's SO PIN is committed and whether
// the committed PIN is a given record, reading and changing nothing.
// *auth.SOAuthenticator implements it.
type SOPINChecker interface {
	SOPINCommitted(ctx context.Context, tenantID string) (bool, error)
	SOPINRecordMatches(ctx context.Context, tenantID, record string) (bool, error)
}

// ClearPendingSystemSOIfEnrolled consumes the pending system SO record only
// once the SO it names is enrolled: its account exists in the system tenant
// with the so role and a live binding to the record's certificate, and the
// committed SO PIN is the record's. Until then the record is kept,
// so the next start's first boot enrols the SO; a node that only waited for
// a leader to replicate the admin may otherwise consume it before the SO
// exists, and a later strict first boot would read it as enrolled. It reports
// whether no unconsumed record remains. Nil users or pins can verify nothing
// and keep the record. A committed PIN that is not the record's, or an
// account bound only to other certificates, keeps the record and returns a
// *SystemSOUnverifiedError: a failed enrollment must not mark the SO enrolled.
func ClearPendingSystemSOIfEnrolled(ctx context.Context, store PendingAdminCertStore, users UserResolver, pins SOPINChecker) (bool, error) {
	so, err := PendingSystemSO(ctx, store)
	if err != nil {
		return false, err
	}
	if so == nil {
		return true, nil
	}
	if users == nil || pins == nil {
		return false, nil
	}
	tenantID := tenantid.System
	account, err := users.GetUserByUsername(ctx, tenantID, so.Username)
	if err != nil || account == nil || account.TenantID != tenantID ||
		!slices.Contains(account.RoleIDs, role.SystemRoleID(tenantID, role.RoleNameSO)) {
		return false, nil
	}
	// Enrollment activates the account last, after its PIN and binding: a
	// bound account still pending stopped before activation (a failure, or
	// a leadership change), and only a boot that still holds this record
	// finishes it.
	if account.Lifecycle == user.LifecyclePending {
		return false, nil
	}
	committed, err := pins.SOPINCommitted(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if !committed {
		return false, nil
	}
	matches := false
	if so.PINRecord != "" {
		if matches, err = pins.SOPINRecordMatches(ctx, tenantID, so.PINRecord); err != nil {
			return false, err
		}
	}
	if !matches {
		return false, &SystemSOUnverifiedError{Username: so.Username, Reason: "the committed SO PIN is not the record's"}
	}
	thumbprint, err := spkiThumbprintFromCertPEM(so.CertPEM)
	if err != nil {
		return false, &SystemSOUnverifiedError{Username: so.Username, Reason: "the record's certificate is unreadable: " + err.Error()}
	}
	now := time.Now().UTC()
	if !slices.ContainsFunc(account.CertBindings, func(b user.CertBinding) bool {
		return b.Thumbprint == thumbprint && !b.IsExpired(now)
	}) {
		if len(account.CertBindings) == 0 {
			// Enrollment binds the certificate after it commits the PIN:
			// an unbound account may still be mid-enrollment.
			return false, nil
		}
		return false, &SystemSOUnverifiedError{Username: so.Username, Reason: "the account holds no live binding to the record's certificate"}
	}
	if err := ClearPendingSystemSO(ctx, store); err != nil {
		return false, err
	}
	return true, nil
}

// ConsumeEnrolledSystemSO marks the pending system SO record consumed when it
// is exactly the record so was read from: same username, certificate and PIN
// record. A first boot that enrolled (or retired) so calls it before the node
// serves, so the record cannot outlive the enrollment and re-bind a key the
// SO's operator withdraws later. An absent, already-consumed or different
// record is left as it is and reported consumed=false; a store fault is
// returned, and the caller must not report the boot successful.
func ConsumeEnrolledSystemSO(ctx context.Context, store PendingAdminCertStore, so *SOConfig) (bool, error) {
	if store == nil || so == nil {
		return false, nil
	}
	pending, err := PendingSystemSO(ctx, store)
	if err != nil {
		return false, err
	}
	if pending == nil || pending.Username != so.Username || pending.PINRecord != so.PINRecord ||
		!bytes.Equal(pending.CertPEM, so.CertPEM) {
		return false, nil
	}
	if err := store.Put(ctx, PendingSystemSOKey, pendingAdminCertConsumedMarker); err != nil {
		return false, &PendingAdminCertStoreError{Op: "consume system SO", Cause: err}
	}
	return true, nil
}

// readPendingSystemSO reads the pending system SO record. Only not-found
// means absent (nil, nil): any other store failure is returned, so a store
// that cannot answer never reads as "no SO" and lets startup or
// consumption proceed past a record it could not see.
func readPendingSystemSO(ctx context.Context, store PendingAdminCertStore) ([]byte, error) {
	raw, err := store.Get(ctx, PendingSystemSOKey)
	if err == nil {
		return raw, nil
	}
	var notFound interface{ KeyNotFound() string }
	if errors.As(err, &notFound) {
		return nil, nil
	}
	return nil, &PendingAdminCertStoreError{Op: "read system SO", Cause: err}
}
