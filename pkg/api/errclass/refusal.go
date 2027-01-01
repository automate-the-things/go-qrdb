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

package errclass

import (
	"errors"

	"github.com/jeremyhahn/go-qrdb/internal/barrierkeywire"
	"github.com/jeremyhahn/go-qrdb/internal/indexpagewire"
	"github.com/jeremyhahn/go-qrdb/internal/wireconflict"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusalEncoder returns the structured refusal of the errors it knows.
type refusalEncoder func(err error) (reason string, md map[string]string, ok bool)

// refusals are the structured refusals a server puts on the wire, in the
// order they are tried. Every reason is unique within replicaforward's
// ErrorDomain, so the order only matters for an error that wraps two.
var refusals = []refusalEncoder{
	replicaforward.Refusal,
	factorConditionRefusal,
	soRoleRefusal,
	userConcurrentUpdateRefusal,
	accountNotPendingRefusal,
	commandConflictRefusal,
	lockRefusal,
	serverWriteRefusal,
	barrierKeyRefusal,
	barrierRefusal,
	adminCredentialRequiresCARefusal,
	backendIsolationRefusal,
	vlogRefusal,
	vectorRefusal,
	featureNotActiveRefusal,
	invalidIsolationPolicyRefusal,
	isolationPolicyChangeRefusal,
	featureGateRefusal,
	placementPolicyRefusal,
	indexPageRefusal,
}

// indexPageRefusal encodes a refused index page -- a limit out of range, a
// position that is not one of the index, an index that cannot be paged -- so
// a remote client rebuilds the same pkg/index error. As with lockRefusal,
// only an error that classifies as its outcome is one. The page errors are
// looked for first, so an error that holds none is not classified again here.
func indexPageRefusal(err error) (string, map[string]string, bool) {
	limit, isLimit := errors.AsType[*index.PageLimitError](err)
	position, isPosition := errors.AsType[*index.InvalidPagePositionError](err)
	unsupported, isUnsupported := errors.AsType[*index.PageUnsupportedError](err)
	if !isLimit && !isPosition && !isUnsupported {
		return "", nil, false
	}
	class := Classify(err)
	switch {
	case isLimit && class == InvalidArgument:
		return indexpagewire.ReasonLimit, indexpagewire.LimitMetadata(limit), true
	case isPosition && class == InvalidArgument:
		return indexpagewire.ReasonInvalidPosition, indexpagewire.InvalidPositionMetadata(position), true
	case isUnsupported && class == FailedPrecondition:
		return indexpagewire.ReasonUnsupported, indexpagewire.UnsupportedMetadata(unsupported), true
	}
	return "", nil, false
}

// featureGateRefusal names the feature a withdrawal was refused for -- one
// whose activation committed, or one the node does not gate -- so the SDK
// rebuilds the typed *featuregate.WithdrawActivatedError and
// *featuregate.UnknownFeatureError on every transport (go-qrdb#2124), and
// the activated feature a binary lacks (*featuregate.UnsupportedFeatureError).
func featureGateRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*featuregate.WithdrawActivatedError](err); ok {
		return featuregate.ReasonWithdrawActivated, e.Metadata(), true
	}
	if e, ok := errors.AsType[*featuregate.UnknownFeatureError](err); ok {
		return featuregate.ReasonUnknownFeature, e.Metadata(), true
	}
	if e, ok := errors.AsType[*featuregate.UnsupportedFeatureError](err); ok {
		return featuregate.ReasonUnsupportedFeature, e.Metadata(), true
	}
	return "", nil, false
}

// vectorRefusal names a missing vector namespace and a dimension that differs
// from its namespace's, so every transport's client rebuilds the SDK's typed
// *NamespaceNotFoundError and *DimensionMismatchError.
func vectorRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*service.NamespaceNotFoundError](err); ok {
		md := (&transport.NamespaceNotFoundError{Namespace: e.Namespace}).Metadata()
		return transport.ReasonVectorNamespaceNotFound, md, true
	}
	if e, ok := errors.AsType[*service.DimensionMismatchError](err); ok {
		md := (&transport.DimensionMismatchError{Expected: e.Expected, Got: e.Actual}).Metadata()
		return transport.ReasonVectorDimensionMismatch, md, true
	}
	return "", nil, false
}

// vlogRefusal encodes the verifiable-log refusals a client rebuilds typed
// (go-qrdb#912): a create of a log that exists, a second checkpoint at one
// tree size, and an expiry on a log that does not allow it.
func vlogRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*vlog.LogExistsError](err); ok {
		return vlog.ReasonLogExists, e.Metadata(), true
	}
	if e, ok := errors.AsType[*vlog.CheckpointExistsError](err); ok {
		return vlog.ReasonCheckpointExists, e.Metadata(), true
	}
	if e, ok := errors.AsType[*vlog.ExpireNotAllowedError](err); ok {
		return vlog.ReasonExpireNotAllowed, e.Metadata(), true
	}
	return "", nil, false
}

// placementPolicyRefusal carries a refused placement policy as the
// transport's typed refusal, so a client on any transport rebuilds it.
func placementPolicyRefusal(err error) (string, map[string]string, bool) {
	w, reason := placementPolicyWire(err)
	if w == nil {
		return "", nil, false
	}
	return reason, w.Metadata(), true
}

// PlacementPolicyWireError returns the transport's typed error for the
// placement-policy refusal err wraps, or nil: the error a remote client
// rebuilds, which an in-process caller is given too.
func PlacementPolicyWireError(err error) error {
	if w, _ := placementPolicyWire(err); w != nil {
		return w
	}
	return nil
}

// placementPolicyWire returns the transport's typed error for the
// placement-policy refusal err wraps and the reason that names it on the
// wire, or nil. A corrupt stored record is none: it wraps the *PolicyError
// its verification met, which is the server's damage, not a refusal of the
// caller's policy.
func placementPolicyWire(err error) (interface {
	error
	Metadata() map[string]string
}, string) {
	if _, ok := errors.AsType[*placementpolicy.CorruptRecordError](err); ok {
		return nil, ""
	}
	if e, ok := errors.AsType[*placementpolicy.PolicyError](err); ok {
		return &transport.PlacementPolicyRefusedError{Tenant: e.Tenant, Epoch: e.Epoch, Reason: string(e.Reason)},
			transport.ReasonPlacementPolicyRefused
	}
	if e, ok := errors.AsType[*placementpolicy.EpochConflictError](err); ok {
		return &transport.PlacementPolicyEpochConflictError{Tenant: e.Tenant, Epoch: e.Epoch, Current: e.Current},
			transport.ReasonPlacementPolicyEpochConflict
	}
	if e, ok := errors.AsType[*placementpolicy.TooFewNodesError](err); ok {
		return &transport.PlacementPolicyTooFewNodesError{Tenant: e.Tenant, Epoch: e.Epoch, Admitted: e.Admitted, Needed: e.Needed},
			transport.ReasonPlacementPolicyTooFewNodes
	}
	if e, ok := errors.AsType[*placementpolicy.TenantMismatchError](err); ok {
		return &transport.PlacementPolicyTenantMismatchError{Tenant: e.Tenant, Policy: e.Policy},
			transport.ReasonPlacementPolicyTenantMismatch
	}
	return nil, ""
}

// Refusal returns the structured refusal err carries -- a reason and its
// metadata, in replicaforward.ErrorDomain -- for a transport to put on the
// wire beside the message, so a forwarding node or a client rebuilds the
// typed error without parsing text. An error that carries none is not one.
// A key provider's outcome is encoded from the outcome alone
// (keyOutcomeEncoded): no reason or metadata comes from a cause it wraps.
func Refusal(err error) (reason string, md map[string]string, ok bool) {
	if err = keyOutcomeEncoded(wireView(err)); err == nil {
		return "", nil, false
	}
	for _, encode := range refusals {
		if reason, md, ok = encode(err); ok {
			return reason, md, true
		}
	}
	return "", nil, false
}

// factorConditionRefusal encodes a conditional factor add refused because
// its condition did not hold.
func factorConditionRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*auth.FactorConditionFailedError](err); ok {
		return auth.ReasonFactorConditionFailed, e.Metadata(), true
	}
	return "", nil, false
}

// soRoleRefusal carries the separation-of-duties refusals of the SO gate
// and of compliance mode (go-qrdb#1129): an SO-exclusive act by a caller
// that is not a separate SO, and a role write or act that would combine the
// SO and Admin roles, naming the tenant.
func soRoleRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*auth.SORoleConflictError](err); ok {
		return auth.ReasonSORoleConflict, e.Metadata(), true
	}
	if _, ok := errors.AsType[*auth.SORoleRequiredError](err); ok {
		return auth.ReasonSORoleRequired, nil, true
	}
	return "", nil, false
}

// userConcurrentUpdateRefusal encodes a user update that lost a race with
// another committed update, so a remote client rebuilds the retryable
// conflict rather than an opaque Aborted. Only an error that classifies as
// Aborted is one: a failed rollback wrapping the lost race is DataLoss, and
// telling the client to re-read and retry it would hide the corruption.
func userConcurrentUpdateRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != Aborted {
		return "", nil, false
	}
	if e, ok := errors.AsType[*user.ConcurrentUpdateError](err); ok {
		return transport.ReasonUserConcurrentUpdate, e.Metadata(), true
	}
	return "", nil, false
}

// accountNotPendingRefusal carries an activation refused because the account
// is not awaiting its first credential (go-qrdb#1764), so every transport
// rebuilds the typed *transport.AccountNotPendingError, distinct from the
// other FailedPrecondition refusals.
func accountNotPendingRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != FailedPrecondition {
		return "", nil, false
	}
	if e, ok := errors.AsType[*user.AccountNotPendingError](err); ok {
		return transport.ReasonAccountNotPending, e.Metadata(), true
	}
	return "", nil, false
}

// commandConflictRefusal encodes a *service.CommandConflictError, a write the
// state machine refused because it conflicts with stored state (a unique
// secondary index), through the internal wireconflict codec, so the client
// types the refusal ErrConflict as the embedded store does.
func commandConflictRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != AlreadyExists {
		return "", nil, false
	}
	if e, ok := errors.AsType[*service.CommandConflictError](err); ok {
		return wireconflict.Reason, wireconflict.Metadata(e.Message), true
	}
	return "", nil, false
}

// lockRefusal encodes a typed lock outcome -- a held lock, a wrong holder, a
// missing lock -- so a remote client rebuilds it with its key, holder and
// tokens rather than a bare status. As with userConcurrentUpdateRefusal, only
// an error that classifies as its outcome is one: a lock error wrapped by an
// error of another class must not reach the client as the lock error.
func lockRefusal(err error) (string, map[string]string, bool) {
	class := Classify(err)
	if e, ok := errors.AsType[*lock.LockHeldError](err); ok && class == Aborted {
		return lock.ReasonLockHeld, e.Metadata(), true
	}
	if e, ok := errors.AsType[*lock.NotLockHolderError](err); ok && class == PermissionDenied {
		return lock.ReasonNotLockHolder, e.Metadata(), true
	}
	if e, ok := errors.AsType[*lock.LockNotFoundError](err); ok && class == NotFound {
		return lock.ReasonLockNotFound, e.Metadata(), true
	}
	return "", nil, false
}

// serverWriteRefusal encodes the refusals a write of the SQLite page store
// reads as an outcome -- a guard that did not hold, a command conflict, an
// exceeded quota, a denied entitlement -- so a remote client rebuilds the
// typed error instead of guessing from a status (REST sends 409 for both
// Aborted and AlreadyExists). As with lockRefusal, only an error that
// classifies as its outcome is one.
func serverWriteRefusal(err error) (string, map[string]string, bool) {
	class := Classify(err)
	if e, ok := errors.AsType[*service.WriteGuardRefusedError](err); ok && class == Aborted {
		return service.ReasonWriteGuardRefused, e.Metadata(), true
	}
	if e, ok := errors.AsType[*service.CommandConflictError](err); ok && class == AlreadyExists {
		return service.ReasonCommandConflict, e.Metadata(), true
	}
	if e, ok := errors.AsType[*quota.ExceededError](err); ok && class == ResourceExhausted {
		return quota.ReasonQuotaExceeded, e.Metadata(), true
	}
	if e, ok := errors.AsType[*quota.EntitlementError](err); ok && class == PermissionDenied {
		return quota.ReasonEntitlementDenied, e.Metadata(), true
	}
	return "", nil, false
}

// barrierRefusal encodes a system-barrier sentinel -- not initialized, a
// credential that does not open the root key, a passphrase change that lost
// a race -- so a remote client rebuilds the sentinel rather than an opaque
// status.
func barrierRefusal(err error) (string, map[string]string, bool) {
	reason, ok := transport.BarrierRefusal(err)
	return reason, nil, ok
}

// barrierKeyRefusal encodes a key provider's typed outcome -- the key refused,
// or the provider unavailable -- with the barrier it is about, so a remote
// client rebuilds *seal.BarrierKeyRefusedError or
// *seal.BarrierKeyUnavailableError and errors.Is and seal.BarrierKeyOutcomeOf
// answer as they do in-process. It is tried before barrierRefusal, so an
// outcome is carried rather than a sentinel its cause may wrap, and, as with
// lockRefusal, only an error that classifies as its outcome is one. The
// refusal's Reason never goes on the wire.
func barrierKeyRefusal(err error) (string, map[string]string, bool) {
	switch Classify(err) {
	case PermissionDenied:
		if e, ok := errors.AsType[*seal.BarrierKeyRefusedError](err); ok {
			return barrierkeywire.ReasonRefused, barrierkeywire.Metadata(e.Barrier), true
		}
	case Unavailable:
		if e, ok := errors.AsType[*seal.BarrierKeyUnavailableError](err); ok {
			return barrierkeywire.ReasonUnavailable, barrierkeywire.Metadata(e.Barrier), true
		}
	}
	return "", nil, false
}

// Message is the text a transport sends for err. A key provider's outcome is
// sent as a fresh error naming only the outcome and its barrier: neither a
// refusal's reason nor the failure behind an outage leaves the node,
// whichever service produced err and whatever class err answers. The
// outermost outcome (seal.BarrierKeyOutcomeOf) picks the text; a provider
// error anywhere in the chain is redacted all the same. Any other error is
// sent as err.Error().
func Message(err error) string {
	return sanitizedKeyOutcome(wireView(err)).Error()
}

// sanitizedKeyOutcome returns, for an error whose outermost key provider outcome is a
// refusal or an outage, that outcome alone: a fresh typed error naming only
// its barrier, with no reason and no cause, so no field a transport builds
// from it (message, reason, metadata, retry detail) can come from what the
// provider wrapped. An outcome found only as its sentinel is that sentinel.
// Any other error, nil included, is returned unchanged.
func sanitizedKeyOutcome(err error) error {
	k := outermostKeyError(err)
	if k == nil {
		return err
	}
	outcome, _ := seal.BarrierKeyOutcomeOf(k)
	refused, isRefused := errors.AsType[*seal.BarrierKeyRefusedError](k)
	down, isDown := errors.AsType[*seal.BarrierKeyUnavailableError](k)
	switch {
	case outcome == seal.BarrierKeyRefused && isRefused:
		return &seal.BarrierKeyRefusedError{Barrier: refused.Barrier}
	case outcome == seal.BarrierKeyRefused:
		return seal.ErrBarrierKeyRefused
	case isDown:
		return &seal.BarrierKeyUnavailableError{Barrier: down.Barrier}
	}
	return seal.ErrBarrierKeyUnavailable
}

// keyOutcomeEncoded is what a transport encodes the structured fields of err
// (reason, metadata, retry detail) from: for an error that carries a key
// provider's outcome, the sanitized outcome when that outcome answers err's
// class; when an outer error decides the class, err's chain with the
// provider's outcome and its cause cut off (pruneKeyErrors), so the outer
// error's own reason -- an unseal failure's BARRIER_UNSEAL_FAILED -- is
// still encoded and nothing the provider wrapped is. Any other error is
// itself.
func keyOutcomeEncoded(err error) error {
	if outermostKeyError(err) == nil {
		return err
	}
	sanitized := sanitizedKeyOutcome(err)
	if Classify(err) != Classify(sanitized) {
		return pruneKeyErrors(err)
	}
	return sanitized
}

// adminCredentialRequiresCARefusal encodes a *ceremony.AdminCredentialRequiresCAError,
// so a gRPC or Unix client rebuilds it and errors.As matches across the wire.
func adminCredentialRequiresCARefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*ceremony.AdminCredentialRequiresCAError](err); ok {
		return ceremony.ReasonAdminCredentialRequiresCA, e.Metadata(), true
	}
	return "", nil, false
}

// featureNotActiveRefusal carries a *feature.NotActiveError to the client
// typed. It applies only while the error still classifies Unavailable, so a
// wrapper that reclassifies it keeps its own wire shape.
func featureNotActiveRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != Unavailable {
		return "", nil, false
	}
	if e, ok := errors.AsType[*feature.NotActiveError](err); ok {
		return transport.ReasonFeatureNotActive, transport.FeatureNotActiveMetadata(e), true
	}
	return "", nil, false
}

// invalidIsolationPolicyRefusal carries a *tenant.InvalidIsolationPolicyError
// to the client typed.
func invalidIsolationPolicyRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != InvalidArgument {
		return "", nil, false
	}
	if e, ok := errors.AsType[*tenant.InvalidIsolationPolicyError](err); ok {
		return transport.ReasonInvalidIsolationPolicy, transport.InvalidIsolationPolicyMetadata(e), true
	}
	return "", nil, false
}

// isolationPolicyChangeRefusal carries a *tenant.IsolationPolicyChangeError
// to the client typed, with the policy it was refused from and to.
func isolationPolicyChangeRefusal(err error) (string, map[string]string, bool) {
	if Classify(err) != FailedPrecondition {
		return "", nil, false
	}
	if e, ok := errors.AsType[*tenant.IsolationPolicyChangeError](err); ok {
		return transport.ReasonIsolationPolicyChange, transport.IsolationPolicyChangeMetadata(e), true
	}
	return "", nil, false
}

// backendIsolationRefusal carries a *database.BackendIsolationConflictError
// to the client with its typed OD-7 reason in the metadata, so a client can
// tell which of the tenant's guarantees the backend would break.
func backendIsolationRefusal(err error) (string, map[string]string, bool) {
	if e, ok := errors.AsType[*database.BackendIsolationConflictError](err); ok {
		return database.ReasonBackendIsolationConflict, e.Metadata(), true
	}
	return "", nil, false
}
