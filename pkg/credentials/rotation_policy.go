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
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// rotationMetaRetries bounds the compare-and-swap retries of a policy
// update. Each retry follows a write that changed the record, so the bound
// is only reached under sustained concurrent writes to one credential.
const rotationMetaRetries = 8

// rotationClaimLease is how long a scheduled rotation's claim excludes
// every other caller. The holder runs the value source and the rotation
// under a deadline of the same length, so it has stopped writing before
// another node may take an expired claim, and a claimant that crashed
// holds the credential for at most one lease.
const rotationClaimLease = 5 * time.Minute

// rotationAttemptTimeout bounds one credential's attempt in a pass: its
// value source and its rotation. An attempt that exceeds it releases its
// claim and stays due, and the pass goes on to the next credential, so one
// slow credential does not starve the rest. The service holds it in a field
// so a test can shorten it.
const rotationAttemptTimeout = 30 * time.Second

// rotationSettleTimeout bounds the one metadata update that releases the
// claim of a failed rotation, which runs past the scheduler's own context. A
// rotation that lands ends its claim in its own version write, under the
// lease. It is a single
// compare-and-swap of a small record; one that cannot land in this time
// leaves the claim to lapse.
const rotationSettleTimeout = 30 * time.Second

// rotationListTimeout bounds the barrier listing that opens a pass. The
// scheduler's context carries no deadline, so a store that never answers
// the listing would otherwise hold the pass, and every later one, forever.
const rotationListTimeout = 30 * time.Second

// rotationClaim is the lease a scheduled rotation takes on a credential's
// metadata record before it invokes the rotation value source, so one
// caller at a time runs a source that may have side effects outside the
// store (a changed database password, a replacement API key).
type rotationClaim struct {
	// ID identifies the holder; only a write naming it ends the claim.
	ID string `json:"id"`

	// Due is the NextRotation the claim was taken for. The completed
	// rotation advances the schedule only while it still reads Due, so
	// a policy change made meanwhile keeps its own schedule.
	Due time.Time `json:"due"`

	// Until is when the claim lapses and another caller may take it.
	Until time.Time `json:"until"`

	// Op is the rotation's operation (credentialMeta.RotationOp) the
	// holder passes the value source.
	Op string `json:"op,omitempty"`
}

// RotationPolicy is a named credential's scheduled-rotation policy. It is
// stored in the credential's metadata record beside its version history.
type RotationPolicy struct {
	// Enabled turns scheduled rotation on. A disabled policy never
	// rotates and needs no valid Interval or RetainVersions.
	Enabled bool `json:"enabled"`

	// Interval is the time between rotations. Must be positive when
	// Enabled.
	Interval time.Duration `json:"interval"`

	// RetainVersions is how many versions, the current one included,
	// survive a scheduled rotation. Must be at least 1 when Enabled.
	RetainVersions int `json:"retain_versions"`
}

// validate refuses an enabled policy the scheduler cannot carry out.
func (p RotationPolicy) validate() error {
	if !p.Enabled {
		return nil
	}
	if p.Interval <= 0 {
		return &InvalidRotationPolicyError{Reason: "interval must be positive"}
	}
	if p.RetainVersions < 1 {
		return &InvalidRotationPolicyError{Reason: "retain versions must be at least 1"}
	}
	return nil
}

// RotationValueSource produces the new value of a scheduled rotation of
// the named credential. go-qrdb generates no credential values: the
// composer that owns value generation (go-quicbaas) supplies the source.
// The service destroys the returned Buffer once the rotation is written.
//
// operation identifies the pending rotation. The service persists it with
// the rotation's claim before it calls the source, and passes the same
// operation to every call for that rotation until the rotation lands: a
// retry after a failed staging write, or a later claimant after a crash.
// A source with an external side effect (changing an upstream password,
// issuing an API key) must be idempotent and recoverable per operation: a
// repeat call with an operation it has seen returns the value that
// operation produced, without repeating the side effect. A rotation that
// lands ends its operation; the next rotation carries a new one.
type RotationValueSource func(ctx context.Context, name, operation string) (*secure.Buffer, error)

// WithRotationValueSource sets the source RotateDue draws new values from.
// Without it RotateDue rotates nothing and reports ErrNoRotationValueSource
// for each due credential.
func WithRotationValueSource(src RotationValueSource) Option {
	return func(s *CredentialService) {
		s.rotationSource = src
	}
}

// SetRotationPolicy stores the named credential's rotation policy. Setting
// an enabled policy schedules the next rotation one Interval from now;
// setting a disabled one clears the schedule.
//
// It refuses an invalid policy, and any policy on a manual service, with
// *InvalidRotationPolicyError, and an unknown credential with
// ErrCredentialNotFound.
func (s *CredentialService) SetRotationPolicy(ctx context.Context, name string, policy RotationPolicy) error {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := validateName(name); err != nil {
		return err
	}
	if s.strategy != StrategyBarrier {
		return &InvalidRotationPolicyError{Reason: "the " + s.strategy + " strategy holds non-resident values and cannot rotate on a schedule"}
	}
	if err := policy.validate(); err != nil {
		return err
	}
	var next time.Time
	if policy.Enabled {
		next = s.now().UTC().Add(policy.Interval)
	}
	if err := s.updatePolicyMeta(ctx, name, func(meta *credentialMeta) {
		p := policy
		meta.Policy = &p
		meta.NextRotation = next
	}); err != nil {
		return err
	}

	s.emitAudit(ctx, "rotation_policy", name, map[string]any{
		"enabled":         policy.Enabled,
		"interval":        policy.Interval.String(),
		"retain_versions": policy.RetainVersions,
	})
	return nil
}

// updatePolicyMeta applies fn to name's metadata and writes the result in one
// conditional write guarded on both the metadata record and the current value:
// the write lands only while the credential still exists, unchanged, so a
// DeleteCredential that completes between the existence read and the write
// fails the guard, and the retry reports ErrCredentialNotFound instead of
// recreating metadata for a deleted credential.
func (s *CredentialService) updatePolicyMeta(ctx context.Context, name string, fn func(*credentialMeta)) error {
	key := metaKey(name)
	for attempt := range rotationMetaRetries {
		written, err := s.tryPolicyMetaWrite(ctx, name, key, attempt == 0, fn)
		if err != nil || written {
			return err
		}
	}
	return &OperationError{Op: "write meta", Cause: ErrRotationMetaContended}
}

// tryPolicyMetaWrite is one attempt of updatePolicyMeta. It reports whether the
// guarded write applied; a refused guard is (false, nil). The copy of the
// current value it reads is wiped on every path.
func (s *CredentialService) tryPolicyMetaWrite(ctx context.Context, name, key string, first bool, fn func(*credentialMeta)) (bool, error) {
	current, exists, err := s.loadBarrierCurrent(ctx, name)
	if err != nil {
		return false, err
	}
	defer secure.Wipe(current)
	if !exists {
		return false, ErrCredentialNotFound
	}
	if current == nil {
		// A non-nil guard value is what requires the value to be present.
		current = []byte{}
	}
	var meta credentialMeta
	raw, getErr := s.store.Get(ctx, key)
	switch {
	case getErr == nil:
		if err := json.Unmarshal(raw, &meta); err != nil {
			return false, &OperationError{Op: "decode meta", Cause: err}
		}
	case errors.Is(getErr, seal.ErrSecretNotFound):
		raw = nil
	default:
		return false, &OperationError{Op: "read meta", Cause: getErr}
	}
	fn(&meta)
	next, err := json.Marshal(&meta)
	if err != nil {
		return false, &OperationError{Op: "encode meta", Cause: err}
	}
	if first && s.testHooks.beforePolicyWrite != nil {
		s.testHooks.beforePolicyWrite()
	}
	applied, err := s.store.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{
			{Key: key, Value: raw},
			{Key: credentialPrefix + name, Value: current},
		},
		[]kvstore.KV{{Key: key, Value: next}})
	if err != nil {
		return false, &OperationError{Op: "write meta", Cause: err}
	}
	return applied, nil
}

// RotationPolicy returns the named credential's rotation policy, the zero
// policy when none is set. An unknown credential is ErrCredentialNotFound.
func (s *CredentialService) RotationPolicy(ctx context.Context, name string) (RotationPolicy, error) {
	policy, _, err := s.RotationStatus(ctx, name)
	return policy, err
}

// NextRotation returns when the named credential's enabled policy next
// falls due, the zero time when no enabled policy is set. An unknown
// credential is ErrCredentialNotFound.
func (s *CredentialService) NextRotation(ctx context.Context, name string) (time.Time, error) {
	_, next, err := s.RotationStatus(ctx, name)
	return next, err
}

// RotationStatus returns the named credential's rotation policy and when
// it next falls due, both from one read of its metadata record, so a
// concurrent SetRotationPolicy is seen wholly or not at all: never an
// enabled policy with no schedule, or a disabled one with a schedule. An
// unknown credential is ErrCredentialNotFound.
func (s *CredentialService) RotationStatus(ctx context.Context, name string) (RotationPolicy, time.Time, error) {
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return RotationPolicy{}, time.Time{}, err
	}
	defer release()
	meta, err := s.rotationMeta(ctx, name)
	if err != nil {
		return RotationPolicy{}, time.Time{}, err
	}
	var policy RotationPolicy
	if meta.Policy != nil {
		policy = *meta.Policy
	}
	return policy, meta.NextRotation, nil
}

// rotationMeta loads the metadata record of an existing credential. A
// manual service keeps no policies, so an existing manual credential reads
// as an empty record.
func (s *CredentialService) rotationMeta(ctx context.Context, name string) (*credentialMeta, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	if s.strategy != StrategyBarrier {
		s.mu.RLock()
		_, exists := s.manualCreds[name]
		s.mu.RUnlock()
		if !exists {
			return nil, ErrCredentialNotFound
		}
		return &credentialMeta{}, nil
	}
	if exists, err := s.barrierExists(ctx, name); err != nil {
		return nil, err
	} else if !exists {
		return nil, ErrCredentialNotFound
	}
	return s.loadBarrierMeta(ctx, name)
}

// RotateDue rotates every credential whose enabled policy is due at now:
// one RotateCredential with a value from the rotation source, a trim of
// the version history down to RetainVersions, and the next rotation
// scheduled one Interval after now. It returns how many credentials it
// rotated, and joins one *RotationError per due credential it could not
// rotate.
//
// Each rotation is claimed first, before the rotation source is invoked,
// by a compare-and-swap of the credential's metadata record that records
// an expiring claim, so when several nodes call RotateDue over the same
// barrier storage, exactly one of them invokes the source for a given due
// credential. The schedule advances only when the claimed rotation lands;
// a rotation that fails releases its claim and leaves the credential due,
// so the next call retries it, and a claim whose holder crashed lapses
// after rotationClaimLease and the credential is due again. A manual service has no policies and rotates
// nothing.
func (s *CredentialService) RotateDue(ctx context.Context, now time.Time) (int, error) {
	// A pass rotates nothing over a store this node's own records have
	// not reached.
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	if s.strategy != StrategyBarrier {
		return 0, nil
	}
	lctx, lcancel := context.WithTimeout(ctx, rotationListTimeout)
	names, err := s.listBarrier(lctx)
	lcancel()
	if err != nil {
		return 0, err
	}
	now = now.UTC()
	rotated := 0
	var errs []error
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		done, err := s.rotateIfDue(ctx, name, now)
		if err != nil {
			shown := name
			if s.CheckNameReserved(name) != nil {
				shown = withheldName
			}
			errs = append(errs, &RotationError{Name: shown, Cause: s.withholdReserved(err, name)})
			continue
		}
		if done {
			rotated++
		}
	}
	return rotated, errors.Join(errs...)
}

// rotateIfDue carries out one credential's policy if it is due at now. It
// reports whether this call rotated the credential.
func (s *CredentialService) rotateIfDue(ctx context.Context, name string, now time.Time) (bool, error) {
	// The scheduler's context carries no deadline: the claim and the
	// retention cleanup each get the attempt bound of their own, so a
	// store that stops answering holds the pass no longer than a stalled
	// rotation does.
	cctx, ccancel := s.attemptContext(ctx)
	claim, cleanup, err := s.claimRotation(cctx, name, now)
	ccancel()
	if claim == nil {
		if cleanup != "" {
			err = errors.Join(err, s.boundedCleanup(ctx, name, cleanup))
		}
		return false, err
	}

	// The holder stops when its lease lapses, so no other caller takes
	// the claim while this one may still write. The remaining lease is
	// read on the clock the claim was taken on. One attempt gets the
	// smaller of that and the attempt bound: past it the claim is released
	// as for any failure, and the caller goes on to the next credential.
	rctx, cancel := context.WithTimeout(ctx, min(s.rotationAttemptTimeout, claim.Until.Sub(s.now())))
	next, err := s.rotateClaimed(rctx, name, claim, now)
	cancel()
	if err != nil {
		// The claim is released even when the scheduler's context ended,
		// the usual cause of a failed rotation; a release that fails
		// anyway is recovered when the claim lapses. Its timeout starts
		// once the rotation has returned, so a rotation that used its
		// whole lease leaves the release its own full bound.
		sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), rotationSettleTimeout)
		defer scancel()
		if rerr := s.releaseRotation(sctx, name, claim); rerr != nil {
			s.logger.Warn("rotation claim left to lapse",
				slog.String("name", name),
				slog.Time("until", claim.Until),
				slog.String("error", rerr.Error()))
		}
		return false, err
	}
	if err := s.boundedCleanup(ctx, name, claim.ID); err != nil {
		return true, err
	}
	s.logger.Info("credential rotated on schedule",
		slog.String("name", name),
		slog.Time("next_rotation", next))
	return true, nil
}

// attemptContext derives the context of one storage step of a scheduled
// rotation (the claim, or the retention cleanup): ctx bounded by the
// attempt timeout, which is fresh for each step.
func (s *CredentialService) attemptContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.rotationAttemptTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, s.rotationAttemptTimeout)
}

// boundedCleanup runs cleanupRotation under its own attempt bound.
func (s *CredentialService) boundedCleanup(ctx context.Context, name, id string) error {
	cctx, cancel := s.attemptContext(ctx)
	defer cancel()
	return s.cleanupRotation(cctx, name, id)
}

// cleanupRotation carries out the retention of the completed scheduled
// rotation id: it deletes the spent staged value, reaps expired versions,
// trims the history down to the RetainVersions of the policy as it stands at
// the trim (pruneBarrierHistory), and then clears the record's pending
// cleanup marker if it still names id. A failure leaves the marker, so the
// next check retries the cleanup without invoking the value source.
func (s *CredentialService) cleanupRotation(ctx context.Context, name, id string) error {
	meta, err := s.loadBarrierMeta(ctx, name)
	if err != nil {
		return err
	}
	// The cleanup is bound to the rotation it was scheduled for: once the
	// record no longer names that rotation's claim, the credential was
	// deleted (and perhaps recreated) or a later rotation owns the
	// cleanup, and nothing of the current record is reaped.
	if meta.PendingCleanup != id {
		return nil
	}
	if err := s.reapSpentStaged(ctx, name, id); err != nil {
		return err
	}
	if _, err := s.gcExpiredVersions(ctx, name); err != nil {
		return err
	}
	if err := s.pruneBarrierHistory(ctx, name, id); err != nil {
		return err
	}
	return s.updateBarrierMeta(ctx, name, "finish cleanup", func(meta *credentialMeta) bool {
		if meta.PendingCleanup != id {
			return false
		}
		meta.PendingCleanup = ""
		return true
	})
}

// reapSpentStaged deletes the staged values a cleanup owns: those for a
// version up to the current one, which are spent or were staged by a
// rotation that lost that version to another. Each is a separate key, so a
// rotation that retained a version keeps it, and a value staged for a later
// version is not touched. The deletes are one batch guarded on the record
// that still names the cleanup's rotation: a credential deleted and
// recreated since numbers its versions afresh, and the value its own
// rotation staged is not this cleanup's to delete.
func (s *CredentialService) reapSpentStaged(ctx context.Context, name, id string) error {
	prefix := StagedKeyPrefix + encodedName(name) + "/"
	for range rotationMetaRetries {
		meta, rawMeta, err := s.readBarrierMeta(ctx, name)
		if err != nil {
			return err
		}
		if meta.PendingCleanup != id || meta.CurrentVersion == 0 {
			return nil
		}
		keys, err := s.store.List(ctx, prefix)
		if err != nil {
			return &OperationError{Op: "list staged rotations", Cause: err}
		}
		var writes []kvstore.KV
		for _, k := range keys {
			// A staged key ends in its version.
			version, err := strconv.ParseUint(strings.TrimPrefix(k, prefix), 10, 64)
			if err != nil || k != stagedKey(name, version) || version > meta.CurrentVersion {
				continue
			}
			writes = append(writes, kvstore.KV{Key: k, Delete: true})
		}
		if len(writes) == 0 {
			return nil
		}
		applied, err := s.store.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: metaKey(name), Value: rawMeta}}, writes)
		if err != nil {
			return &OperationError{Op: "delete staged rotation", Cause: err}
		}
		if applied {
			return nil
		}
	}
	return &OperationError{Op: "delete staged rotation", Cause: ErrRotationMetaContended}
}

// claimRotation takes the rotation claim on name when its enabled policy is
// due at now and no other caller holds an unexpired claim. It returns the
// claim, or a nil claim when this call must not rotate. With a nil claim it
// also returns the record's pending cleanup, the claim ID of a completed
// rotation whose retention still has to run; it returns none while another
// caller holds an unexpired claim, whose rotation cleans up after itself.
// An unexpired claim is judged, and a new claim's lease timed, at its
// acquisition on the service clock, not at now.
func (s *CredentialService) claimRotation(ctx context.Context, name string, now time.Time) (*rotationClaim, string, error) {
	var (
		claim    *rotationClaim
		cleanup  string
		noSource bool
	)
	err := s.updateBarrierMeta(ctx, name, "claim rotation", func(meta *credentialMeta) bool {
		claim, cleanup, noSource = nil, meta.PendingCleanup, false
		// The lease is timed from its acquisition, not from the pass's
		// now: one pass may have spent leases on earlier credentials.
		acquired := s.now().UTC()
		p := meta.Policy
		if p == nil || !p.Enabled || meta.NextRotation.After(now) || !meta.DeletedAt.IsZero() {
			return false
		}
		if meta.Claim != nil && meta.Claim.Until.After(acquired) {
			// Another caller holds this rotation, and its cleanup.
			cleanup = ""
			return false
		}
		if s.rotationSource == nil {
			noSource = true
			return false
		}
		// The rotation's operation is written with its first claim, before
		// the source runs, and kept by every later claim until it lands.
		if meta.RotationOp == "" {
			meta.RotationOp = rand.Text()
		}
		claim = &rotationClaim{ID: rand.Text(), Due: meta.NextRotation, Until: acquired.Add(rotationClaimLease), Op: meta.RotationOp}
		cleanup = ""
		meta.Claim = claim
		return true
	})
	if err != nil {
		return nil, "", err
	}
	if noSource {
		return nil, cleanup, ErrNoRotationValueSource
	}
	return claim, cleanup, nil
}

// rotateClaimed draws a value from the rotation source and makes it the
// current version, keeping the previous one for the history trim, and
// returns the NextRotation it leaves. The value is staged under the next
// version before it becomes current, and the write that advances the version
// also ends claim and the interval it was taken for. An attempt that failed
// between the two leaves the staged value, which the next claimant lands
// instead of invoking the source again, so the source is called once per
// interval.
func (s *CredentialService) rotateClaimed(ctx context.Context, name string, claim *rotationClaim, now time.Time) (time.Time, error) {
	sched := &scheduledRotation{claim: claim, now: now}
	staged, version, err := s.stagedRotation(ctx, name)
	if err != nil {
		return time.Time{}, err
	}
	if staged != nil {
		defer secure.Wipe(staged)
		sched.resumed, sched.staged = true, version
		_, err := s.rotateCredential(ctx, name, RotateOptions{NewValue: staged, retainPrevious: true, schedule: sched})
		return sched.next, err
	}
	value, err := s.rotationSource(ctx, name, claim.Op)
	if err != nil {
		// A source that fails may still hand back a buffer: it is
		// destroyed, so no copy of a value it produced outlives the
		// attempt.
		if value != nil {
			value.Destroy()
		}
		return time.Time{}, err
	}
	if value == nil {
		return time.Time{}, ErrEmptyCredentialValue
	}
	defer value.Destroy()
	err = value.WithBytes(func(b []byte) error {
		_, err := s.rotateCredential(ctx, name, RotateOptions{NewValue: b, retainPrevious: true, schedule: sched})
		return err
	})
	return sched.next, err
}

// stagedRotation returns the value an earlier scheduled rotation of name
// staged and did not land, with the version it is staged for, or nil when
// there is none. Only the version the metadata record names is resumed, and
// only while it is still the next version: a staged record the metadata does
// not name is never read, whatever its key.
func (s *CredentialService) stagedRotation(ctx context.Context, name string) ([]byte, uint64, error) {
	meta, err := s.loadBarrierMeta(ctx, name)
	if err != nil {
		return nil, 0, err
	}
	if meta.Staged == 0 {
		return nil, 0, nil
	}
	current, exists, err := s.loadBarrierCurrent(ctx, name)
	if err != nil {
		return nil, 0, err
	}
	secure.Wipe(current)
	if _, next := rotationVersions(meta.CurrentVersion, exists); meta.Staged != next {
		return nil, 0, nil
	}
	staged, err := s.store.Get(ctx, stagedKey(name, meta.Staged))
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		// Any other failure is not absence: reading it as absence would
		// invoke the rotation source again for a value already staged.
		return nil, 0, &OperationError{Op: "read staged rotation", Cause: err}
	}
	return staged, meta.Staged, nil
}

// settle ends the claim in the metadata write that lands its rotation and
// schedules the next one an Interval after now, unless the policy or its
// schedule changed meanwhile. It records the NextRotation it leaves. A claim
// that lapsed and was taken by another caller is that caller's to end.
func (r *scheduledRotation) settle(meta *credentialMeta) {
	if meta.Claim != nil && meta.Claim.ID == r.claim.ID {
		meta.Claim = nil
		meta.PendingCleanup = r.claim.ID
		if p := meta.Policy; p != nil && p.Enabled && meta.NextRotation.Equal(r.claim.Due) {
			meta.NextRotation = r.now.Add(p.Interval)
		}
	}
	r.next = meta.NextRotation
}

// releaseRotation ends claim after its rotation failed, leaving NextRotation
// where it was, so the credential is due again at the next check rather
// than an Interval later.
func (s *CredentialService) releaseRotation(ctx context.Context, name string, claim *rotationClaim) error {
	return s.updateBarrierMeta(ctx, name, "release rotation", func(meta *credentialMeta) bool {
		if meta.Claim == nil || meta.Claim.ID != claim.ID {
			return false
		}
		meta.Claim = nil
		return true
	})
}

// pruneBarrierHistory deletes the non-current versions the policy no longer
// retains: all but the newest RetainVersions-1. History is appended in
// rotation order, so the newest are at its end. The policy is the one in the
// record read here, with the history it trims, and not the one the rotation
// was claimed under: an operator may have changed it while the value source
// ran, and a policy disabled or removed since trims nothing.
func (s *CredentialService) pruneBarrierHistory(ctx context.Context, name, id string) error {
	reaped, err := s.reapBarrierVersions(ctx, name, func(meta *credentialMeta) ([]credentialMetaEntry, bool) {
		// The trim is re-bound to the scheduled rotation on the record
		// it reads, and the batch is guarded on that record: a
		// credential deleted and recreated since the cleanup began
		// numbers its versions afresh, and its history is not this
		// rotation's to trim.
		if meta.PendingCleanup != id {
			return nil, false
		}
		p := meta.Policy
		if p == nil || !p.Enabled {
			return nil, false
		}
		excess := len(meta.History) - (p.RetainVersions - 1)
		if excess <= 0 {
			return nil, false
		}
		return append([]credentialMetaEntry(nil), meta.History[:excess]...), true
	})
	if err != nil {
		return err
	}
	if reaped > 0 {
		s.emitAudit(ctx, "gc", name, map[string]any{"reaped": reaped})
	}
	return nil
}

// updateBarrierMeta applies fn to the credential's metadata record with a
// compare-and-swap, so a concurrent claim, rotation, policy change or
// history trim is never overwritten. It is the one writer of the record:
// on a conflict it re-reads the record and applies fn again, so fn must
// derive its change from the record it is given. fn reports whether the
// record needs writing; false leaves it untouched. An absent record is
// created with a put-if-absent. A failed or contended write is reported as
// an *OperationError for op.
func (s *CredentialService) updateBarrierMeta(ctx context.Context, name, op string, fn func(*credentialMeta) bool) error {
	key := metaKey(name)
	for range rotationMetaRetries {
		var meta credentialMeta
		raw, getErr := s.store.Get(ctx, key)
		switch {
		case getErr == nil:
			if err := json.Unmarshal(raw, &meta); err != nil {
				return &OperationError{Op: "decode meta", Cause: err}
			}
		case !errors.Is(getErr, seal.ErrSecretNotFound):
			// Only an absent record starts from the zero value: fn must
			// not decide on metadata that could not be read.
			return &OperationError{Op: "read meta", Cause: getErr}
		}
		if !fn(&meta) {
			return nil
		}
		next, err := json.Marshal(&meta)
		if err != nil {
			return &OperationError{Op: "encode meta", Cause: err}
		}
		var written bool
		if getErr != nil {
			written, err = s.store.PutIfAbsent(ctx, key, next)
		} else {
			written, err = s.store.CompareAndSwap(ctx, key, raw, next)
		}
		if err != nil {
			return &OperationError{Op: op, Cause: err}
		}
		if written {
			return nil
		}
	}
	return &OperationError{Op: op, Cause: ErrRotationMetaContended}
}
