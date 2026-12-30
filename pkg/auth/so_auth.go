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

package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/pbkdf2"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/kdf"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	// soPINCommitPrefix is the KV key prefix for hash-committed SO PINs.
	// Full key: __sys:so-pin-commit/{tenantID}.
	soPINCommitPrefix = "__sys:so-pin-commit/"

	// The costs below are those of the first record form, which does not
	// record them ("A:" and "P:" records). They only verify records already
	// stored, so they never change; a new record carries its own costs.

	// argon2idTime is the Argon2id iteration count.
	argon2idTime = 3

	// argon2idMemory is the Argon2id memory in KiB (64 MiB).
	argon2idMemory = 64 * 1024

	// argon2idThreads is the Argon2id parallelism.
	argon2idThreads = 4

	// argon2idKeyLen is the derived key length in bytes.
	argon2idKeyLen = 32

	// pbkdf2Iterations is the PBKDF2-SHA256 iteration count per NIST SP 800-132.
	pbkdf2Iterations = 600_000

	// pbkdf2KeyLen is the PBKDF2 derived key length in bytes.
	pbkdf2KeyLen = 32

	// pinHashRecordLen is the total length of a first-form hash record:
	// kdfTag (1 byte) + ':' + saltHex (64 bytes) + ':' + hashHex (64 bytes) = 131 bytes.
	//
	// kdfTags:
	//   'A' = Argon2id
	//   'P' = PBKDF2-SHA256
	pinHashRecordLen = 1 + 1 + 64 + 1 + 64
)

var (
	// ErrSOPINNotSet is returned when VerifySOPIN is called before SetSOPIN.
	ErrSOPINNotSet = errors.New("auth: SO PIN not set for tenant")

	// ErrSOPINInvalid is returned when the presented PIN does not match.
	ErrSOPINInvalid = errors.New("auth: SO PIN verification failed")

	// ErrSOPINEmptyTenant is returned when the tenantID is empty.
	ErrSOPINEmptyTenant = errors.New("auth: tenant ID is required for SO PIN operations")

	// ErrSOPINEmptyPIN is returned when the PIN bytes are empty.
	ErrSOPINEmptyPIN = errors.New("auth: SO PIN must not be empty")

	// ErrSOPINAlreadySet is returned when SetSOPIN is called for a tenant
	// that already has a PIN committed.
	ErrSOPINAlreadySet = errors.New("auth: SO PIN already set for tenant; use RotateSOPIN to change it")

	// ErrSOPINChanged is returned by RotateSOPIN when the stored PIN record
	// changed between the old PIN's verification and the write of the new
	// one: a concurrent rotation won, and this one wrote nothing.
	ErrSOPINChanged = errors.New("auth: SO PIN changed concurrently; rotation not applied")

	// ErrNilStore is returned when a nil KVStore is provided.
	ErrNilStore = errors.New("auth: nil kv store provided")
)

// SOAuthenticator verifies SO dual-factor authentication:
// mTLS identity (established externally) + in-band PIN on every request.
//
// The PIN is hash-committed at SO bootstrap via SetSOPIN using Argon2id
// (standard mode) or PBKDF2-SHA256 (FIPS mode). The hash record is
// persisted at __sys:so-pin-commit/{tenantID} via Raft so all nodes can
// verify. Verification is constant-time.
//
// PIN material is held in *secure.Buffer instances and destroyed
// immediately after hashing.
type SOAuthenticator struct {
	store  kvstore.KVStore
	audit  audit.AuditLogger
	logger *slog.Logger

	// lockout counts failed SO PIN checks per tenant (SOPINLockout), the
	// one lockout every SO PIN check on the node is held to.
	lockout *SOPINLockout

	// lockoutClock overrides the SO PIN lockout's clock (see
	// WithSOPINLockoutClock). It is read only while building lockout, in
	// NewSOAuthenticator; nil means the lockout runs on time.Now, as in
	// production.
	lockoutClock func() time.Time

	// auditFailure is what VerifySOPIN does when a verification outcome
	// cannot be recorded (go-qrdb#445).
	//
	// Its ZERO VALUE is audit.FailClosed, so an SOAuthenticator built without
	// WithSOAuditFailurePolicy -- by a test, an embedder, or a future
	// constructor nobody remembered to update -- refuses rather than reports a
	// second factor that passed with nothing in the trail to say so.
	//
	// It is the SAME operator lever the authorization middleware reads,
	// auth.audit_failure_policy, resolved once at the boot and handed to both.
	// Two keys would reintroduce the split this field exists to remove.
	auditFailure audit.FailurePolicy
}

// SOOption configures an SOAuthenticator at construction.
type SOOption func(*SOAuthenticator)

// WithSOAuditFailurePolicy selects what VerifySOPIN does when it cannot record
// a verification outcome. Not applying it leaves audit.FailClosed, the zero
// value.
//
// It takes the value an embedder already resolved from
// auth.audit_failure_policy for the authorization middleware. There is no
// second configuration key: go-qrdb#445 ruled ONE posture across both
// assertions, because "two postures with one lever" is what left the most
// privileged action in the system on the weaker one.
func WithSOAuditFailurePolicy(p audit.FailurePolicy) SOOption {
	return func(a *SOAuthenticator) { a.auditFailure = p }
}

// WithSOPINLockoutClock makes the SO PIN lockout read time from clock
// instead of time.Now. Production never sets it; a test does, so a lockout
// backoff is judged against the clock the test controls rather than
// however much wall-clock time actually elapsed between two calls -- which
// a loaded host can stretch well past a short backoff with no code at
// fault, turning a deterministic lockout assertion into a flake.
func WithSOPINLockoutClock(clock func() time.Time) SOOption {
	return func(a *SOAuthenticator) { a.lockoutClock = clock }
}

// NewSOAuthenticator constructs an SOAuthenticator. store, auditLogger and
// logger must all be non-nil.
//
// With no options the audit failure posture is audit.FailClosed: a PIN
// verification whose outcome cannot be recorded is refused.
func NewSOAuthenticator(store kvstore.KVStore, auditLogger audit.AuditLogger, logger *slog.Logger, opts ...SOOption) (*SOAuthenticator, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if auditLogger == nil {
		return nil, ErrNilAuditLogger
	}
	if logger == nil {
		return nil, ErrNilLogger
	}
	a := &SOAuthenticator{store: store, audit: auditLogger, logger: logger}
	for _, opt := range opts {
		opt(a)
	}
	// Built after the options loop so WithSOPINLockoutClock's clock reaches
	// the lockout at construction; SOPINLockout has no way to change its
	// clock once built.
	a.lockout = NewSOPINLockout(a.lockoutClock, WithKnownGoodStore(soKnownGoodStore{store: store}))
	return a, nil
}

// soAuthComponent names this subsystem on the audit-failure counters and on
// the *audit.GateError VerifySOPIN returns.
const soAuthComponent = "so-auth"

var (
	// ErrNilAuditLogger is returned when a nil audit logger is provided to auth constructors.
	ErrNilAuditLogger = errors.New("auth: nil audit logger provided")

	// ErrNilLogger is returned when a nil slog logger is provided to auth constructors.
	ErrNilLogger = errors.New("auth: nil logger provided")
)

// SetSOPIN commits the hash of newPIN for the given tenant. It uses Argon2id
// in standard mode or PBKDF2-SHA256 in FIPS mode (see fipsEnabled).
//
// newPIN stays the caller's: its plaintext is borrowed (secure.Secret.WithBytes)
// only for the length check and the KDF, and is never copied out. A nil newPIN
// is ErrSOPINEmptyPIN.
// Returns ErrSOPINAlreadySet if a PIN is already committed for the tenant.
//
// ITS AUDIT RECORDS ARE BEST-EFFORT, AND THAT IS THE CONSIDERED ANSWER, not an
// omission go-qrdb#445 missed. SetSOPIN is an administrative MUTATION, not a
// gate: nothing is waiting on its record for permission to proceed. The
// success record is written AFTER store.Put has already replicated the commit
// through Raft, so propagating a failed write would report a completed
// operation as failed -- the operator retries, gets ErrSOPINAlreadySet, and
// now believes the PIN is both unset and already set. There is no rollback an
// emitter may perform (a compensating delete is a second Raft write on the
// strength of a failed audit write, which is the fallback this feature
// forbids), so the honest posture is the one EmitBestEffort documents: log,
// count qrdb_audit_write_failures_total{component="so-auth"}, and let the
// truthful result stand. The two failure records are post-hoc for the same
// reason -- the operation is already being refused and a lost record cannot
// make it more refused.
//
// VerifySOPIN is the opposite shape and is gated; see emitVerify.
func (a *SOAuthenticator) SetSOPIN(ctx context.Context, tenantID string, newPIN *secure.Secret) error {
	if tenantID == "" {
		return ErrSOPINEmptyTenant
	}
	if err := requirePIN(ctx, newPIN); err != nil {
		return err
	}

	// Refuse an already-committed PIN before paying for the KDF. This read is
	// only the fast refusal: the conditional create in putPINRecord is what
	// decides a race between two enrolments.
	key := soPINCommitPrefix + tenantID
	existing, err := a.store.Get(ctx, key)
	if err != nil {
		return &OperationError{Op: "store get", Cause: err}
	}
	if existing != nil {
		return ErrSOPINAlreadySet
	}

	// The borrow spans the KDF, so a concurrent Destroy cannot unmap the PIN's
	// pages while the hash still runs over them (go-qrdb#74). Holding it
	// across the KDF is safe: nothing in hashPIN reenters the Secret, the one
	// thing that deadlocks inside a borrow (go-qrdb#145).
	var record string
	err = borrowSealedPIN(ctx, newPIN, func(pin []byte) error {
		var herr error
		record, herr = hashPIN(pin)
		return herr
	})
	if err != nil {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "set",
			Outcome:  audit.OutcomeFailure + ":hash",
		})
		return err
	}
	return a.putPINRecord(ctx, tenantID, key, record)
}

// HashSOPIN hashes pin into the record SetSOPIN stores, for a caller that
// must carry an SO's PIN to the node that commits it without carrying the
// PIN itself: the first-boot hand-off of the system SO, which replicates
// this record and commits it with CommitSOPINRecord. pin is not modified.
func HashSOPIN(pin []byte) (string, error) {
	if len(pin) == 0 {
		return "", ErrSOPINEmptyPIN
	}
	return hashPIN(pin)
}

// CommitSOPINRecord commits record, made by HashSOPIN, as tenantID's SO PIN.
// It is SetSOPIN for a PIN hashed elsewhere: the same once-only commit
// (ErrSOPINAlreadySet when a PIN is set), the same audit. A record that is
// not a HashSOPIN record is ErrSOPINInvalid.
func (a *SOAuthenticator) CommitSOPINRecord(ctx context.Context, tenantID, record string) error {
	if tenantID == "" {
		return ErrSOPINEmptyTenant
	}
	if !validPINRecord(record) {
		return ErrSOPINInvalid
	}
	return a.putPINRecord(ctx, tenantID, soPINCommitPrefix+tenantID, record)
}

// SOPINCommitted reports whether tenantID's SO PIN is committed. It reads
// the record and changes nothing: first boot uses it to consume the pending
// system SO record only once the SO it names is enrolled.
func (a *SOAuthenticator) SOPINCommitted(ctx context.Context, tenantID string) (bool, error) {
	if tenantID == "" {
		return false, ErrSOPINEmptyTenant
	}
	existing, err := a.store.Get(ctx, soPINCommitPrefix+tenantID)
	if err != nil {
		return false, &OperationError{Op: "store get", Cause: err}
	}
	return existing != nil, nil
}

// SOPINRecordMatches reports whether tenantID's committed SO PIN record is
// record, comparing them in constant time. It changes nothing: first boot
// uses it to prove a PIN an earlier enrolment committed is this one's.
func (a *SOAuthenticator) SOPINRecordMatches(ctx context.Context, tenantID, record string) (bool, error) {
	if tenantID == "" {
		return false, ErrSOPINEmptyTenant
	}
	existing, err := a.store.Get(ctx, soPINCommitPrefix+tenantID)
	if err != nil {
		return false, &OperationError{Op: "store get", Cause: err}
	}
	if existing == nil {
		return false, nil
	}
	return subtle.ConstantTimeCompare(existing, []byte(record)) == 1, nil
}

// validPINRecord reports whether record is one verifyPINImpl can check: a
// record hashPINImpl writes, with its KDF and costs inside, or one of the
// first form, a known KDF tag, then a hex salt and a hex hash of 32 bytes each.
func validPINRecord(record string) bool {
	if kdf.ValidateRecord(record) == nil {
		return true
	}
	if len(record) != pinHashRecordLen || (record[0] != 'A' && record[0] != 'P') ||
		record[1] != ':' || record[66] != ':' {
		return false
	}
	_, saltErr := hex.DecodeString(record[2:66])
	_, hashErr := hex.DecodeString(record[67:])
	return saltErr == nil && hashErr == nil
}

// putPINRecord stores tenantID's SO PIN record under key and audits it.
func (a *SOAuthenticator) putPINRecord(ctx context.Context, tenantID, key, record string) error {
	// The first set is a conditional create, not an absence check followed by
	// a Put: two enrolments racing past a Get would both write, and the later
	// one would silently replace the PIN the earlier caller was told it set.
	// PutIfAbsent admits exactly one; a store that cannot promise that is
	// refused rather than degraded to the racy read-then-write.
	store, ok := a.store.(kvstore.AtomicKVStore)
	var stored bool
	err := kvstore.ErrAtomicWriteUnsupported
	if ok {
		stored, err = store.PutIfAbsent(ctx, key, []byte(record))
	}
	if err != nil {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "set",
			Outcome:  audit.OutcomeFailure + ":store",
		})
		return &OperationError{Op: "store put", Cause: err}
	}
	if !stored {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "set",
			Outcome:  audit.OutcomeFailure + ":already-set",
		})
		return ErrSOPINAlreadySet
	}

	a.logger.Info("SO PIN committed", slog.String("tenantID", tenantID))
	audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
		TenantID: tenantID,
		Resource: "so-pin",
		Action:   "set",
		Outcome:  audit.OutcomeSuccess,
	})
	return nil
}

// VerifySOPIN checks whether presentedPIN matches the committed hash for the
// tenant. Verification is constant-time to prevent timing attacks.
// presentedPIN stays the caller's: its plaintext is borrowed
// (secure.Secret.WithBytes) only inside the comparison. A nil presentedPIN is
// ErrSOPINEmptyPIN.
//
// IT FAILS CLOSED ON AN UNRECORDABLE OUTCOME (go-qrdb#445). A nil return is
// the second factor passing, and what the caller does next is rekey a barrier,
// enrol a custodian or sign a CSR. So the verification record GATES that
// operation exactly as the authorization decision one layer out does, and a
// factor that passes with nothing in the trail to say so is precisely the
// event an audit trail exists to capture.
//
// When the record cannot be written and the posture is audit.FailClosed --
// the default -- the returned error is an *audit.GateError wrapping the sink's
// own failure, NOT ErrSOPINInvalid. The distinction is load-bearing: a caller
// that flattened them would tell a security officer holding a perfectly good
// PIN that the PIN was wrong, on a node whose audit disk was full. Every
// transport answers it 503 / UNAVAILABLE via
// middleware.ClassifyAuthError -- "retry", never "you are not permitted".
func (a *SOAuthenticator) VerifySOPIN(ctx context.Context, tenantID string, presentedPIN *secure.Secret) error {
	if tenantID == "" {
		return ErrSOPINEmptyTenant
	}
	if err := requirePIN(ctx, presentedPIN); err != nil {
		return err
	}
	return a.verifySOPIN(ctx, tenantID, func(fn func([]byte) error) error {
		return borrowSealedPIN(ctx, presentedPIN, fn)
	})
}

// requirePIN refuses a missing or empty PIN with ErrSOPINEmptyPIN, borrowing
// it only to read its length. An error opening it is returned unchanged.
// borrowSealedPIN lends a sealed PIN's bytes to fn for fn's duration only. It
// is a variable so a test can observe that the KDF runs inside the borrow.
var borrowSealedPIN = func(ctx context.Context, pin *secure.Secret, fn func([]byte) error) error {
	return pin.WithBytes(ctx, fn)
}

func requirePIN(ctx context.Context, pin *secure.Secret) error {
	if pin == nil {
		return ErrSOPINEmptyPIN
	}
	return pin.WithBytes(ctx, func(b []byte) error {
		if len(b) == 0 {
			return ErrSOPINEmptyPIN
		}
		return nil
	})
}

// verifySOPIN is VerifySOPIN over a PIN that borrow lends for the length of
// the comparison.
func (a *SOAuthenticator) verifySOPIN(ctx context.Context, tenantID string, borrow func(func([]byte) error) error) error {
	key := soPINCommitPrefix + tenantID
	record, err := a.store.Get(ctx, key)
	if err != nil {
		return &OperationError{Op: "store get", Cause: err}
	}
	if record == nil {
		if gateErr := a.emitVerify(ctx, tenantID, audit.OutcomeFailure+":not-set"); gateErr != nil {
			return gateErr
		}
		return ErrSOPINNotSet
	}

	// The borrow spans the KDF, so a concurrent Destroy cannot unmap the PIN's
	// pages while the hash still runs over them (go-qrdb#74). Holding it
	// across the KDF is safe: nothing in verifyPIN reenters the PIN, the one
	// thing that deadlocks inside a borrow (go-qrdb#145).
	//
	// The comparison runs under the tenant's SO PIN lockout, on the counter
	// of the caller (CallerPrincipal): once the free failures are
	// spent, even the right PIN is refused, uncompared, until the backoff
	// passes.
	//
	// Only a mismatch counts: a PIN that cannot be opened is not a guess, and
	// its error is returned as it is.
	err = a.lockout.Check(ctx, tenantID, CallerPrincipal(ctx), func() error {
		mismatch := false
		if oerr := borrow(func(pin []byte) error {
			mismatch = verifyPIN(pin, string(record)) != nil
			return nil
		}); oerr != nil {
			return oerr
		}
		if mismatch {
			return ErrSOPINInvalid
		}
		return nil
	}, func(err error) bool { return errors.Is(err, ErrSOPINInvalid) })
	var locked *SOPINLockedError
	if errors.As(err, &locked) {
		if gateErr := a.emitVerify(ctx, tenantID, audit.OutcomeFailure+":locked"); gateErr != nil {
			return gateErr
		}
		return err
	}
	if err != nil && !errors.Is(err, ErrSOPINInvalid) {
		return err
	}
	if err != nil {
		if gateErr := a.emitVerify(ctx, tenantID, audit.OutcomeFailure+":invalid"); gateErr != nil {
			return gateErr
		}
		return ErrSOPINInvalid
	}

	return a.emitVerify(ctx, tenantID, audit.OutcomeSuccess)
}

// emitVerify records one SO-PIN verification outcome and reports whether the
// record landed, per the configured posture.
//
// EVERY verification outcome goes through here, success and refusal alike, and
// all three are GATING rather than post-hoc: nothing has committed at this
// point, and what follows a nil return is the caller performing the most
// privileged operation the system offers. Before go-qrdb#445 all three were
// audit.EmitBestEffort, so an SO factor could pass, its record could fail to
// write, and the caller was told the factor passed.
//
// The refusal branches are gated too, and deliberately. Making only the
// success fail closed would be two rules inside one function -- "we answer
// only what we could record, except when we were going to refuse anyway" --
// and the caller is refused either way; what changes is that it is told to
// RETRY (the node could not record) rather than told its PIN was wrong, which
// under an audit outage is the honest answer and the one a recovering operator
// can act on.
//
// The refusal is NOT itself recorded: the only sink is the one that just
// failed, and writing to it again is the retry this feature forbids. It rides
// qrdb_audit_gate_failures_total{component="so-auth"} and an ERROR log line
// instead -- see audit.EmitGated.
func (a *SOAuthenticator) emitVerify(ctx context.Context, tenantID, outcome string) error {
	return audit.EmitGated(ctx, a.audit, soAuthComponent, a.auditFailure, audit.AuditEvent{
		TenantID: tenantID,
		Resource: "so-pin",
		Action:   "verify",
		Outcome:  outcome,
	})
}

// RotateSOPIN replaces the committed SO PIN hash for the tenant. It verifies
// the old PIN before accepting the new one.
//
// THE GATE IS FAIL-CLOSED AND THE MUTATION RECORD IS NOT, which is the same
// split SetSOPIN documents rather than an inconsistency. The old-PIN check
// delegates to VerifySOPIN, so an unrecordable verification refuses the
// rotation with an *audit.GateError before anything is written. The records of
// the rotation ITSELF are post-hoc: the failure ones accompany an error the
// caller is already getting, and the success one is written after store.Put
// has committed the new hash, where refusing would leave the caller believing
// the old PIN still works.
func (a *SOAuthenticator) RotateSOPIN(ctx context.Context, tenantID string, oldPIN, newPIN []byte) error {
	if tenantID == "" {
		return ErrSOPINEmptyTenant
	}
	if len(newPIN) == 0 {
		return ErrSOPINEmptyPIN
	}

	// Read the record the old PIN is verified against, so the write below
	// replaces exactly that record and nothing a concurrent rotation wrote.
	key := soPINCommitPrefix + tenantID
	prev, err := a.store.Get(ctx, key)
	if err != nil {
		return &OperationError{Op: "store get", Cause: err}
	}

	// Verify the old PIN first. verifySOPIN emits its own failure audit events.
	if len(oldPIN) == 0 {
		return ErrSOPINEmptyPIN
	}
	oldBuf, err := newPINBuffer(oldPIN)
	if err != nil {
		return err
	}
	defer oldBuf.Destroy()
	if err := a.verifySOPIN(ctx, tenantID, oldBuf.WithBytes); err != nil {
		return err
	}

	newBuf, err := newPINBuffer(newPIN)
	if err != nil {
		return err
	}
	defer newBuf.Destroy()

	// The borrow spans the KDF, not just the read that fetches the slice, so a
	// concurrent Destroy cannot unmap the PIN's pages while the hash still runs
	// over them (go-qrdb#74). Holding it across the KDF is safe: nothing in
	// hashPIN or verifyPIN reenters this buffer, the one thing that deadlocks
	// inside a borrow (go-qrdb#145).
	var record string
	err = newBuf.WithBytes(func(pin []byte) error {
		var herr error
		record, herr = hashPIN(pin)
		return herr
	})
	if err != nil {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "rotate",
			Outcome:  audit.OutcomeFailure + ":hash",
		})
		return err
	}

	// A compare-and-swap against the verified record: a rotation that lost a
	// race (or a delayed write) cannot overwrite a later PIN.
	store, ok := a.store.(kvstore.AtomicKVStore)
	var swapped bool
	err = kvstore.ErrAtomicWriteUnsupported
	if ok {
		swapped, err = store.CompareAndSwap(ctx, key, prev, []byte(record))
	}
	if err != nil {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "rotate",
			Outcome:  audit.OutcomeFailure + ":store",
		})
		return &OperationError{Op: "store put", Cause: err}
	}
	if !swapped {
		audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
			TenantID: tenantID,
			Resource: "so-pin",
			Action:   "rotate",
			Outcome:  audit.OutcomeFailure + ":changed",
		})
		return ErrSOPINChanged
	}

	a.logger.Info("SO PIN rotated", slog.String("tenantID", tenantID))
	audit.EmitBestEffort(ctx, a.audit, "so-auth", audit.AuditEvent{
		TenantID: tenantID,
		Resource: "so-pin",
		Action:   "rotate",
		Outcome:  audit.OutcomeSuccess,
	})
	return nil
}

// fipsEnabled reports whether FIPS 140 mode is in effect. Detection is
// delegated to the stack-wide predicate in go-quicraft/pkg/seal (re-exported
// as seal.FIPSEnabled), which keys off crypto/fips140.Enabled first and
// treats GOFIPS140=off as disabled — the previous local implementation read
// only the environment variable and misread "off" as FIPS-ENABLED.
func fipsEnabled() bool {
	return quicraftseal.FIPSEnabled()
}

// hashPIN derives a hash record from the PIN bytes. The record is pkg/seal/kdf's:
//
//	version:params:salt:hash
//
// which names the KDF (Argon2id, or PBKDF2-SHA256 in FIPS mode) and the costs
// the hash was derived with. A 32-byte random salt is generated for each call.
//
// hashPIN and verifyPIN are variables for the same reason cryptoRandRead above
// is: they are the only points inside the PIN borrow a test can observe. The
// property under test is a LOCK LIFETIME — that the borrow is held across the
// KDF rather than merely across the slice-header read — and a lifetime is only
// visible from inside the window it covers (go-qrdb#74).
// pinBuffer is the protected-memory buffer a PIN lives in while it is hashed:
// the borrow, and the destroy that ends its life.
//
// An interface rather than *secure.Buffer so a test can observe that the KDF
// runs INSIDE the borrow callback. That is the property these three methods
// were changed for, and it is not observable from outside the window it covers
// — which is why the previous Bytes() form survived every success and error
// test in this package (go-qrdb#74).
type pinBuffer interface {
	WithBytes(fn func([]byte) error) error
	Destroy()
}

// newPINBuffer seals a PIN into protected memory, consuming src. A variable
// for the same reason as the KDFs below: it is the injection point for the
// borrow observation.
var newPINBuffer = func(src []byte) (pinBuffer, error) {
	return secure.NewBufferFromBytes(src)
}

var hashPIN = hashPINImpl

var verifyPIN = verifyPINImpl

func hashPINImpl(pin []byte) (string, error) {
	salt := readerFunc(cryptoRandRead)
	var hasher kdf.Hasher
	if fipsEnabled() {
		// PBKDF2-SHA256 per NIST SP 800-132.
		h := kdf.NewPBKDF2SHA256Hasher()
		h.SetRand(salt)
		hasher = h
	} else {
		h := kdf.NewArgon2idHasher()
		h.SetRand(salt)
		hasher = h
	}
	record, err := hasher.Hash(pin)
	if err != nil {
		// The caller refused an empty PIN and the costs are the production
		// defaults, so what is left to fail is the salt.
		return "", &OperationError{Op: "generate salt", Cause: err}
	}
	return record, nil
}

// readerFunc is an io.Reader over cryptoRandRead's signature.
type readerFunc func([]byte) (int, error)

// Read implements io.Reader.
func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// verifyPIN checks presentedPIN against the stored hash record using
// constant-time comparison. The KDF and its costs are read from the record; a
// record of the first form names only its KDF and is derived at the costs that
// form always used.
func verifyPINImpl(presentedPIN []byte, record string) error {
	if strings.HasPrefix(record, "v") {
		if err := kdf.Verify(presentedPIN, record); err != nil {
			return ErrSOPINInvalid
		}
		return nil
	}
	if len(record) < 3 {
		return ErrSOPINInvalid
	}
	kdfTag := record[0]
	rest := record[2:] // skip "X:"

	// Split "saltHex:hashHex".
	colonIdx := -1
	for i, c := range rest {
		if c == ':' {
			colonIdx = i
			break
		}
	}
	if colonIdx < 0 {
		return ErrSOPINInvalid
	}

	saltHex := rest[:colonIdx]
	hashHex := rest[colonIdx+1:]

	salt, err := hex.DecodeString(saltHex)
	if err != nil {
		return ErrSOPINInvalid
	}
	storedHash, err := hex.DecodeString(hashHex)
	if err != nil {
		return ErrSOPINInvalid
	}

	var derived []byte
	switch kdfTag {
	case 'P':
		derived = pbkdf2.Key(presentedPIN, salt, pbkdf2Iterations, pbkdf2KeyLen, sha256.New)
	case 'A':
		derived = argon2.IDKey(presentedPIN, salt, argon2idTime, argon2idMemory, argon2idThreads, argon2idKeyLen)
	default:
		return ErrSOPINInvalid
	}

	// Constant-time comparison.
	if subtle.ConstantTimeCompare(derived, storedHash) != 1 {
		return ErrSOPINInvalid
	}
	return nil
}

// cryptoRandRead is the package-level randomness source. It can be replaced
// in tests to simulate read failures.
var cryptoRandRead = func(b []byte) (int, error) {
	return io.ReadFull(rand.Reader, b)
}
