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

package seal

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/crypto/shamir"

	"github.com/jeremyhahn/go-qrdb/pkg/clock"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// The one quorum accumulator.
//
// Every operation a share set authorizes — unseal, seal, root token, rekey
// and recovery — runs through SubmitHolderShare and the round type below.
// There is no other way to put a share toward a quorum: the unauthenticated
// string-share entry points are gone.
//
// A round counts a share only when:
//
//  1. the named holder is in the domain's roster and is not being removed by
//     the round (a revocation);
//  2. the holder has not already contributed to the round — M means M
//     distinct holders, not M shares;
//  3. the HolderVerifier accepts the holder's factor proof; and
//  4. the share's x-coordinate is the holder's own share index, so a holder
//     cannot submit somebody else's share, or two shares.
//
// The roster the round checks against is pinned (by digest) when the round
// opens, and the quorum's reconstructed key must open the blob that roster is
// bound to, so the roster the holders were checked against is exactly the
// roster the completing key authenticates.

// quorumRoundKey identifies one round.
type quorumRoundKey struct {
	domain QuorumDomain
	op     QuorumOp
}

// quorumRound is one operation's accumulating quorum.
type quorumRound struct {
	domain       QuorumDomain
	op           QuorumOp
	roster       *HolderRoster
	rosterDigest []byte
	expiresAt    time.Time

	// rekey carries the resolved parameters of an OpRekey round.
	rekey *RekeyParams

	contributors map[string]bool
	indexes      map[int]bool
	shares       []*shamir.ProtectedShare

	// seal is what a completed OpSeal round runs: the completing
	// submission's seal function (SubmitHolderShareWith), set once the
	// round is detached.
	seal func() error

	// stopExpiry cancels the round's expiry timer (see armLocked), set
	// while the round is in the rounds map.
	stopExpiry func() bool

	// expiryDone is closed when the round's expiry goroutine (see armLocked)
	// has returned: the sweep has run, or the timer was stopped.
	expiryDone chan struct{}
}

// destroy wipes every accumulated share.
func (r *quorumRound) destroy() {
	if r.stopExpiry != nil {
		r.stopExpiry()
		r.stopExpiry = nil
	}
	for _, s := range r.shares {
		s.Destroy()
	}
	r.shares = nil
}

// info renders the round's public state.
func (r *quorumRound) info() *QuorumRoundInfo {
	info := &QuorumRoundInfo{
		Domain:    r.domain,
		Op:        r.op,
		Required:  r.roster.Threshold,
		Submitted: len(r.shares),
		ExpiresAt: r.expiresAt,
	}
	if r.rekey != nil {
		info.NewThreshold = r.rekey.Threshold
		info.Policy = r.rekey.Policy
		info.Remove = append([]string(nil), r.rekey.Remove...)
	}
	return info
}

// RekeyParams describes a redistribution. Zero fields keep the domain's
// current values. The new total is not a parameter: it is the number of
// active holders the distributor reports once Remove is excluded.
type RekeyParams struct {
	// Threshold is the new M; zero keeps the current threshold.
	Threshold int

	// Policy is the new factor policy; empty keeps the current policy.
	Policy FactorPolicy

	// Remove names holders to revoke. They cannot contribute to the round
	// and receive no share from it.
	Remove []string

	// Admit, when set, is called once the rekey has been validated and just
	// before its round opens; an error refuses the rekey, unchanged, with no
	// round opened. The holder authority records the opening here, so the
	// record exists before the effect (ceremony's holder-rekey-start).
	Admit func() error
}

// QuorumRoundInfo is the public state of an open round.
type QuorumRoundInfo struct {
	// Domain and Op identify the round.
	Domain QuorumDomain
	Op     QuorumOp

	// Required is M, the number of distinct holders the round needs.
	Required int

	// Submitted is how many holders have contributed.
	Submitted int

	// ExpiresAt is when the round's shares are wiped if M is not reached.
	ExpiresAt time.Time

	// NewThreshold, Policy and Remove describe an OpRekey round's result.
	NewThreshold int
	Policy       FactorPolicy
	Remove       []string
}

// HolderSubmission is one holder's share toward a quorum.
type HolderSubmission struct {
	// Domain is the key domain the share belongs to.
	Domain QuorumDomain

	// Op is the operation the share is consent to.
	Op QuorumOp

	// Holder is the submitting holder's username.
	Holder string

	// Proof authenticates Holder; see HolderVerifier.
	Proof HolderProof

	// Share is the base64 share value, exactly as the holder's envelope
	// carried it. SubmitHolderShare takes ownership and wipes it.
	Share []byte
}

// QuorumOutcome reports what a submission did.
type QuorumOutcome struct {
	// Domain and Op identify the round.
	Domain QuorumDomain
	Op     QuorumOp

	// Required is M; Submitted is how many holders have contributed.
	Required  int
	Submitted int

	// Complete is true when this submission reached M and the operation ran.
	Complete bool

	// RootToken is set when an OpRootToken round completed.
	RootToken *RootToken

	// Rekey is set when an OpRekey round completed.
	Rekey *ShamirInitParams
}

// SetClock installs the clock quorum rounds are dated and expired on. The
// default is the real clock; a nil clock restores it.
func (b *StorageBarrier) SetClock(c clock.Clock) {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	b.clk = c
}

// quorumClockLocked returns the clock quorum rounds are dated and expired on.
// Must be called with quorumMu held.
func (b *StorageBarrier) quorumClockLocked() clock.Clock {
	if b.clk == nil {
		return clock.Real()
	}
	return b.clk
}

// quorumNowLocked reads the quorum clock. Must be called with quorumMu held.
func (b *StorageBarrier) quorumNowLocked() time.Time {
	return b.quorumClockLocked().Now()
}

// SetHolderVerifier installs the verifier that authenticates share holders.
// Until one is installed every submission is refused.
func (b *StorageBarrier) SetHolderVerifier(v HolderVerifier) {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	b.holderVerifier = v
}

// quorumTTL returns the configured round lifetime.
func (b *StorageBarrier) quorumTTL() time.Duration {
	if cfg := b.shamirConfig(); cfg != nil && cfg.QuorumTTL > 0 {
		return cfg.QuorumTTL
	}
	return DefaultShareTTL
}

// checkOpState refuses an operation the barrier's state cannot run. A sealed
// barrier runs the unseal and recovery rounds and nothing else: a root token
// minted while sealed would grant past the seal.
func (b *StorageBarrier) checkOpState(op QuorumOp) error {
	sealed := b.state.Load() == stateSealed
	switch {
	case op.RunsSealed() && !sealed:
		return ErrAlreadyUnsealed
	case !op.RunsSealed() && sealed:
		return ErrSealed
	}
	return nil
}

// roundLocked returns the open round for key, discarding one that expired or
// whose roster has since been replaced. Rounds other than OpRekey open on
// demand. Must be called with quorumMu held.
func (b *StorageBarrier) roundLocked(key quorumRoundKey, roster *HolderRoster, digest []byte) (*quorumRound, error) {
	if r, ok := b.rounds[key]; ok {
		if b.quorumNowLocked().Before(r.expiresAt) && bytes.Equal(r.rosterDigest, digest) {
			return r, nil
		}
		r.destroy()
		delete(b.rounds, key)
	}
	if key.op == OpRekey {
		return nil, ErrQuorumRoundNotOpen
	}
	r := &quorumRound{
		domain:       key.domain,
		op:           key.op,
		roster:       roster,
		rosterDigest: digest,
		expiresAt:    b.quorumNowLocked().Add(b.quorumTTL()),
		contributors: make(map[string]bool),
		indexes:      make(map[int]bool),
	}
	b.armLocked(key, r)
	return r, nil
}

// StartRekey opens a rekey round for domain. The round needs a fresh quorum
// of the domain's current holders — excluding any being removed — and on
// completion redistributes the key to the remaining active holders with the
// given parameters. Revoking a holder is a StartRekey that removes them.
//
// The redistribution is validated up front against the distributor, so a
// rekey that would leave fewer holders than its threshold is refused before
// any holder is asked for a share.
func (b *StorageBarrier) StartRekey(ctx context.Context, domain QuorumDomain, params RekeyParams) (*QuorumRoundInfo, error) {
	if !OpRekey.ValidIn(domain) {
		return nil, &QuorumOpInvalidError{Domain: domain, Op: OpRekey}
	}
	if err := b.checkOpState(OpRekey); err != nil {
		return nil, err
	}
	if b.distributor == nil {
		return nil, ErrCeremonyDistributorNotConfigured
	}
	_, roster, digest, err := b.loadWrapped(ctx, domain)
	if err != nil {
		return nil, err
	}

	resolved := RekeyParams{Threshold: params.Threshold, Policy: params.Policy, Remove: params.Remove}
	if resolved.Threshold == 0 {
		resolved.Threshold = roster.Threshold
	}
	if resolved.Policy == "" {
		resolved.Policy = roster.Policy
	}
	if !resolved.Policy.Valid() {
		return nil, &InvalidRosterError{Reason: "unknown factor policy " + string(resolved.Policy)}
	}
	remove := make(map[string]bool, len(resolved.Remove))
	for _, name := range resolved.Remove {
		if _, ok := roster.Holder(name); !ok {
			return nil, &HolderNotInRosterError{Holder: name}
		}
		remove[name] = true
	}
	// The current quorum must still be reachable without the removed holders.
	if remaining := roster.Total - len(remove); remaining < roster.Threshold {
		return nil, &RevocationBreaksQuorumError{Threshold: roster.Threshold, Remaining: remaining}
	}
	// And the new share set must be distributable.
	next, err := b.distributor.PrepareRoster(ctx, domain, resolved.Threshold, resolved.Policy, resolved.Remove)
	if err != nil {
		return nil, err
	}
	if resolved.Threshold < 2 || next.Total < resolved.Threshold {
		return nil, &RevocationBreaksQuorumError{Threshold: resolved.Threshold, Remaining: next.Total}
	}

	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	key := quorumRoundKey{domain: domain, op: OpRekey}
	if err := b.refuseStaleRosterLocked(ctx, key, digest); err != nil {
		return nil, err
	}
	if r, ok := b.rounds[key]; ok {
		if b.quorumNowLocked().Before(r.expiresAt) && bytes.Equal(r.rosterDigest, digest) {
			return nil, ErrQuorumRoundInProgress
		}
		r.destroy()
	}
	if params.Admit != nil {
		if err := params.Admit(); err != nil {
			return nil, err
		}
	}
	r := &quorumRound{
		domain:       domain,
		op:           OpRekey,
		roster:       roster,
		rosterDigest: digest,
		expiresAt:    b.quorumNowLocked().Add(b.quorumTTL()),
		rekey:        &resolved,
		contributors: make(map[string]bool),
		indexes:      make(map[int]bool),
	}
	b.armLocked(key, r)

	// The opening is recorded by the holder authority that opened it
	// (ceremony's holder-rekey-start), the one emitter of that event.
	return r.info(), nil
}

// SubmitHolderShare counts one authenticated holder's share toward the
// domain's round for the operation, and runs the operation when the round
// reaches its threshold. sub.Share is wiped before return whatever happens.
// A completed OpSeal round seals this barrier (Seal); SubmitHolderShareWith
// supplies the seal instead.
func (b *StorageBarrier) SubmitHolderShare(ctx context.Context, sub *HolderSubmission) (*QuorumOutcome, error) {
	return b.SubmitHolderShareWith(ctx, sub, b.Seal)
}

// SubmitHolderShareWith is SubmitHolderShare with the seal a completed OpSeal
// round runs supplied by the caller: once the quorum is met and its shares
// have reconstructed this barrier's root key, seal runs in place of Seal and
// its error is returned. A cluster seal passes a function that records the
// seal cluster-wide before it wipes any key; below quorum, with shares that
// do not authenticate, and for every other operation, seal never runs. A nil
// seal is Seal.
func (b *StorageBarrier) SubmitHolderShareWith(ctx context.Context, sub *HolderSubmission, seal func() error) (*QuorumOutcome, error) {
	if seal == nil {
		seal = b.Seal
	}
	if sub == nil {
		return nil, ErrShamirCombineFailed
	}
	defer secure.Wipe(sub.Share)
	if !sub.Op.ValidIn(sub.Domain) {
		return nil, &QuorumOpInvalidError{Domain: sub.Domain, Op: sub.Op}
	}
	if err := b.checkOpState(sub.Op); err != nil {
		return nil, err
	}
	if b.holderVerifier == nil {
		return nil, ErrHolderVerifierNotConfigured
	}
	if err := b.holderVerifier.AdmitSubmission(ctx, sub.Domain); err != nil {
		return nil, err
	}
	if sub.Op == OpRecover {
		if err := b.refuseOwnerKeyRecover(ctx); err != nil {
			return nil, err
		}
	}
	roster, digest, err := b.quorumRoster(ctx, sub.Domain, sub.Op)
	if err != nil {
		return nil, err
	}
	return b.submitAgainst(ctx, sub, roster, digest, seal)
}

// refuseOwnerKeyRecover refuses a recovery share for a barrier whose stored
// root key is an owner-key one with *OwnerKeyCeremonyRequiredError, before the
// share is counted. It reads the record, because a sealed barrier that has not
// been opened in this process has no active strategy.
func (b *StorageBarrier) refuseOwnerKeyRecover(ctx context.Context) error {
	blob, err := b.persistedRootKeyBlob(ctx)
	if errors.Is(err, ErrNotInitialized) {
		return nil // the roster read says what is missing
	}
	if err != nil {
		return err
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return ErrCorruptRootKey
	}
	if sealed.Strategy == StrategyOwnerKey {
		return &OwnerKeyCeremonyRequiredError{}
	}
	return nil
}

// submitAgainst admits sub against roster, the domain's roster as read at
// digest, and finishes the round when it completes; a completed OpSeal round
// runs seal.
func (b *StorageBarrier) submitAgainst(ctx context.Context, sub *HolderSubmission, roster *HolderRoster, digest []byte, seal func() error) (*QuorumOutcome, error) {
	b.quorumMu.Lock()
	if err := b.refuseStaleRosterLocked(ctx, quorumRoundKey{domain: sub.Domain, op: sub.Op}, digest); err != nil {
		b.quorumMu.Unlock()
		return nil, err
	}
	round, outcome, err := b.admitLocked(ctx, sub, roster, digest)
	b.quorumMu.Unlock()
	if err != nil || !outcome.Complete {
		return outcome, err
	}
	// The round is detached: finishing it (an unseal, a redistribution) can
	// be slow and must not hold other submissions up.
	defer round.destroy()
	round.seal = seal
	return b.finishRound(ctx, round, outcome)
}

// refuseStaleRosterLocked settles which roster is current when the round open
// for key was opened on a different roster from digest, the one the caller
// read before taking the lock. The roster is re-read: if digest is no longer
// current the caller's read is the stale one, and it is refused with
// *StaleRosterError so the newer round and the shares counted in it survive.
// Otherwise the open round is the stale one, and roundLocked replaces it as
// before. Must be called with quorumMu held.
func (b *StorageBarrier) refuseStaleRosterLocked(ctx context.Context, key quorumRoundKey, digest []byte) error {
	r, ok := b.rounds[key]
	if !ok || bytes.Equal(r.rosterDigest, digest) {
		return nil
	}
	_, current, err := b.quorumRoster(ctx, key.domain, key.op)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, digest) {
		return &StaleRosterError{Domain: key.domain}
	}
	return nil
}

// admitLocked runs the admission checks and adds the share. When the round
// reaches its threshold it is detached and returned for finishing. Must be
// called with quorumMu held.
//
// The proof is verified FIRST. The sealed window admits submissions
// anonymously, so nothing about the holder or the round may be revealed to a
// caller who cannot authenticate as the holder: a name outside the roster, a
// holder being revoked and a holder who has already submitted all answer an
// unverified proof exactly as any holder does, with *HolderAuthenticationError
// carrying the verifier's error. Only a proof that verifies learns that its
// holder is revoked or has already submitted.
func (b *StorageBarrier) admitLocked(ctx context.Context, sub *HolderSubmission, roster *HolderRoster, digest []byte) (*quorumRound, *QuorumOutcome, error) {
	if b.holderVerifier == nil {
		return nil, nil, ErrHolderVerifierNotConfigured
	}
	// The state is checked again under the lock: Seal and unseal change it
	// before they sweep the rounds the change ends, so a submission that
	// passed the unlocked check cannot open a round behind the sweep.
	if err := b.checkOpState(sub.Op); err != nil {
		return nil, nil, err
	}
	key := quorumRoundKey{domain: sub.Domain, op: sub.Op}
	round, err := b.roundLocked(key, roster, digest)
	if err != nil {
		return nil, nil, err
	}
	if err := b.holderVerifier.VerifyHolder(ctx, sub.Domain, sub.Op, sub.Holder, round.roster, round.rosterDigest, sub.Proof); err != nil {
		b.logger.Warn("share holder authentication refused",
			slog.String("domain", string(sub.Domain)), slog.String("op", string(sub.Op)),
			slog.String("holder", sub.Holder), slog.String("error", err.Error()))
		// The refusal is recorded by the holder verifier that refused it
		// (ceremony's holder-quorum-submit), the one emitter of that event.
		return nil, nil, &HolderAuthenticationError{Holder: sub.Holder, Err: err}
	}
	holder, ok := round.roster.Holder(sub.Holder)
	if !ok {
		return nil, nil, &HolderNotInRosterError{Holder: sub.Holder}
	}
	if round.rekey != nil {
		for _, name := range round.rekey.Remove {
			if name == sub.Holder {
				return nil, nil, &HolderRevokedError{Holder: sub.Holder}
			}
		}
	}
	if round.contributors[sub.Holder] {
		return nil, nil, &HolderAlreadySubmittedError{Holder: sub.Holder}
	}

	// NewProtectedShare wipes the value on success and leaves it on a
	// validation failure; the deferred wipe in SubmitHolderShare covers both.
	// BOUNDED EXCEPTION to server.secure_memory_budget_mib: go-quicraft's
	// NewProtectedShare allocates outside the process budget (go-quicraft#204).
	// Here it is reachable only by an authenticated holder, once per holder
	// per round, so at most Total enclaves per round.
	share, err := shamir.NewProtectedShare(holder.ShareIndex, round.roster.Threshold, round.roster.Total, sub.Share)
	if err != nil {
		return nil, nil, &ShamirError{Sentinel: ErrShamirCombineFailed, Op: "protect share", Cause: err}
	}
	x, err := shareXCoordinate(share)
	if err != nil || x != holder.ShareIndex || round.indexes[x] {
		share.Destroy()
		return nil, nil, &ShareIndexMismatchError{Holder: sub.Holder, Want: holder.ShareIndex}
	}

	round.contributors[sub.Holder] = true
	round.indexes[x] = true
	round.shares = append(round.shares, share)

	outcome := &QuorumOutcome{
		Domain:    sub.Domain,
		Op:        sub.Op,
		Required:  round.roster.Threshold,
		Submitted: len(round.shares),
	}
	// The submission is recorded by the holder verifier that authenticated it
	// (ceremony's holder-quorum-submit); the round's completion is recorded
	// here, as quorum-complete.
	if outcome.Submitted < outcome.Required {
		return round, outcome, nil
	}
	outcome.Complete = true
	delete(b.rounds, key)
	return round, outcome, nil
}

// shareXCoordinate reads a protected share's x-coordinate. The value is the
// base64 of [version][x][y...]; only the first four base64 characters are
// decoded, into a buffer wiped before return.
func shareXCoordinate(share *shamir.ProtectedShare) (int, error) {
	x := -1
	err := share.WithValue(func(v []byte) error {
		if len(v) < 4 {
			return ErrShamirCombineFailed
		}
		var head [3]byte
		defer secure.Wipe(head[:])
		if _, err := base64.StdEncoding.Decode(head[:], v[:4]); err != nil {
			return ErrShamirCombineFailed
		}
		x = int(head[1])
		return nil
	})
	return x, err
}

// finishRound reconstructs the round's key, authenticates it (and the pinned
// roster) by opening the domain's wrapped blob, and runs the operation.
func (b *StorageBarrier) finishRound(ctx context.Context, round *quorumRound, outcome *QuorumOutcome) (*QuorumOutcome, error) {
	secretEnclave, err := combineProtected(round.shares)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrShamirCombineFailed, Cause: err}
	}
	defer func() {
		if derr := secretEnclave.Destroy(); derr != nil {
			b.logger.Warn("reconstructed Shamir secret enclave release reported a non-fatal problem",
				slog.String("error", derr.Error()))
		}
	}()
	round.destroy()

	// If the domain was redistributed while this round was open, its shares
	// reconstruct a key that no longer exists and the unwrap below fails with
	// ErrUnsealKeyMismatch: every distribution has a fresh key and a unique
	// roster digest, so no extra check is needed here.
	//
	// The key is read in place: secretEnclave's borrow is held across
	// resolveDomainKey, so the configured AEADProvider — an interface
	// consumers implement — receives the enclave's own locked pages and never
	// a heap copy (go-qrdb#145). The root key is decrypted into a protected
	// buffer allocated inside that borrow; it is a different object, so the
	// nesting is safe (pkg/secure's doc, "Nesting"). An armed barrier's first
	// quorum keys it from the same borrow instead (keyFromArming), which
	// reaches no other borrow of secretEnclave.
	arming := b.armingFor(round)
	var rootKey *secure.Buffer
	opened := false
	err = secretEnclave.WithBytes(func(key []byte) error {
		opened = true
		if arming != nil {
			return b.keyFromArming(ctx, arming, key)
		}
		var resolveErr error
		rootKey, resolveErr = b.resolveDomainKey(ctx, round.domain, key)
		return resolveErr
	})
	if err != nil {
		if !opened {
			return nil, &ShamirError{Sentinel: ErrShamirCombineFailed, Op: "read reconstructed key", Cause: err}
		}
		b.denyRound(round)
		return nil, err
	}
	if arming != nil {
		return b.roundComplete(round, outcome), nil
	}
	defer rootKey.Destroy()

	if err := quorumFinishers[round.op](ctx, b, round, rootKey, outcome); err != nil {
		return nil, err
	}
	return b.roundComplete(round, outcome), nil
}

// denyRound records a completed round whose key did not resolve.
func (b *StorageBarrier) denyRound(round *quorumRound) {
	emitAudit(b.config.AuditLogger, "quorum-complete", "barrier", b.config.RootKeyPath, "deny",
		map[string]string{"domain": string(round.domain), "op": string(round.op)})
}

// roundComplete records a completed round whose operation ran.
func (b *StorageBarrier) roundComplete(round *quorumRound, outcome *QuorumOutcome) *QuorumOutcome {
	emitAudit(b.config.AuditLogger, "quorum-complete", "barrier", b.config.RootKeyPath, "allow",
		map[string]string{"domain": string(round.domain), "op": string(round.op),
			"submitted": itoa(outcome.Submitted), "required": itoa(outcome.Required)})
	b.logger.Info("share-holder quorum complete",
		slog.String("domain", string(round.domain)), slog.String("op", string(round.op)),
		slog.Int("holders", outcome.Submitted))
	return outcome
}

// quorumFinisher runs a completed round's operation with the authenticated
// root key, which it must not retain.
type quorumFinisher func(ctx context.Context, b *StorageBarrier, round *quorumRound, rootKey *secure.Buffer, outcome *QuorumOutcome) error

// quorumFinishers dispatches a completed round to its operation.
var quorumFinishers = map[QuorumOp]quorumFinisher{
	OpUnseal: func(ctx context.Context, b *StorageBarrier, _ *quorumRound, rootKey *secure.Buffer, _ *QuorumOutcome) error {
		return b.unsealFromRootKey(ctx, rootKey, StrategyShamir)
	},
	OpRecover: func(ctx context.Context, b *StorageBarrier, _ *quorumRound, rootKey *secure.Buffer, _ *QuorumOutcome) error {
		return b.unsealFromRootKey(ctx, rootKey, StrategyID("recovery"))
	},
	OpSeal: func(_ context.Context, _ *StorageBarrier, round *quorumRound, _ *secure.Buffer, _ *QuorumOutcome) error {
		return round.seal()
	},
	OpRootToken: func(_ context.Context, _ *StorageBarrier, _ *quorumRound, rootKey *secure.Buffer, outcome *QuorumOutcome) error {
		token, err := deriveRootToken(rootKey)
		if err != nil {
			return err
		}
		outcome.RootToken = token
		return nil
	},
	OpRekey: func(ctx context.Context, b *StorageBarrier, round *quorumRound, rootKey *secure.Buffer, outcome *QuorumOutcome) error {
		params, err := b.redistribute(ctx, round.domain, rootKey, round.rekey.Threshold, round.rekey.Policy, round.rekey.Remove, 0)
		if err != nil {
			return err
		}
		outcome.Rekey = params
		return nil
	},
}

// newQuorumRounds returns the empty round table.
func newQuorumRounds() map[quorumRoundKey]*quorumRound {
	return make(map[quorumRoundKey]*quorumRound)
}

// quorumState is embedded in StorageBarrier.
type quorumState struct {
	quorumMu       sync.Mutex
	rounds         map[quorumRoundKey]*quorumRound
	holderVerifier HolderVerifier
	// clk is the clock a round's expiry is read from; nil means the real
	// clock. Guarded by quorumMu, like the rounds it dates.
	clk clock.Clock
	// redistributions holds one redistribution slot per domain
	// (QuorumDomain -> chan struct{}); see lockRedistribution.
	redistributions sync.Map
	// arming is the roster and unseal-key check a keyless node takes its
	// first unseal quorum against (ArmShamir); nil once the node is keyed.
	arming atomic.Pointer[shamirArming]
	// pending is the first node's unseal key between PrepareShamir and
	// CompleteShamir, in memory only.
	pending atomic.Pointer[shamirPending]
}

// armLocked registers r under key and schedules its expiry sweep: when the TTL
// passes on the quorum clock, the round's share buffers are destroyed even if
// no further share ever arrives. The caller holds quorumMu.
func (b *StorageBarrier) armLocked(key quorumRoundKey, r *quorumRound) {
	b.rounds[key] = r
	timer := b.quorumClockLocked().NewTimer(b.quorumTTL())
	stop := make(chan struct{})
	done := make(chan struct{})
	r.expiryDone = done
	go func() {
		defer close(done)
		select {
		case <-timer.C():
			b.expireRound(key, r)
		case <-stop:
		}
	}()
	r.stopExpiry = func() bool {
		stopped := timer.Stop()
		close(stop)
		return stopped
	}
}

// expireRound destroys r if it is still the open round for key. A round that
// completed or was replaced has left the map and is owned by whoever detached
// it, so it is left alone.
func (b *StorageBarrier) expireRound(key quorumRoundKey, r *quorumRound) {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	if b.rounds[key] != r {
		return
	}
	r.destroy()
	delete(b.rounds, key)
}

// destroyRounds destroys every open round's share buffers. Seal and Close call
// it: shares held toward an unseal must not outlive the barrier they were
// submitted to.
func (b *StorageBarrier) destroyRounds() {
	b.destroyRoundsWhere(func(quorumRoundKey) bool { return true })
}

// destroyDomainRounds destroys every open round of domain. A redistribution or
// deletion of the domain's share set calls it: the shares those rounds hold
// reconstruct a key that no longer wraps anything, so they do not wait for
// their TTL.
func (b *StorageBarrier) destroyDomainRounds(domain QuorumDomain) {
	b.destroyRoundsWhere(func(key quorumRoundKey) bool { return key.domain == domain })
}

// destroyUnrunnableRounds destroys every open round whose operation the
// barrier's state now refuses (checkOpState). Unseal calls it: an unseal or
// recovery round can no longer complete, so its shares go at once. A round
// whose operation still runs is left to finish.
func (b *StorageBarrier) destroyUnrunnableRounds() {
	b.destroyRoundsWhere(func(key quorumRoundKey) bool { return b.checkOpState(key.op) != nil })
}

// destroyRoundsWhere destroys and removes every open round whose key matches.
func (b *StorageBarrier) destroyRoundsWhere(match func(quorumRoundKey) bool) {
	b.quorumMu.Lock()
	defer b.quorumMu.Unlock()
	for key, r := range b.rounds {
		if match(key) {
			r.destroy()
			delete(b.rounds, key)
		}
	}
}
