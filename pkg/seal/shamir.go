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
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/crypto/shamir"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// InitializeShamir initializes the barrier under Shamir custody and
// distributes the unseal key to the enrolled share holders.
//
// The EpochBarrier generates the root key during Initialize; the root key is
// then wrapped under a fresh random unseal key bound to the holder roster (see
// unsealkey.go and holders.go), and the UNSEAL KEY — never the root key — is
// split M-of-N and sealed to the holders through the CeremonyDistributor. No
// share material is returned. The indirection is what lets a rekey revoke
// every earlier share, and the roster binding is what lets a sealed barrier
// authenticate the holders who submit.
//
// A ShamirStrategy must be registered: the old credential-mode split (sharing
// a passphrase instead of a wrapped key) is gone, because it had no wrapped
// blob to bind a roster into.
//
// The threshold and share count come from b.config.Shamir (set through
// SetShamirConfig); the share count must equal the number of enrolled holders.
// policy is the factor policy for the share set; empty selects
// FactorPolicyDesignated.
//
// Initialization is all or nothing. If it fails at any step, the root key is
// discarded and deleted, so storage and status are sealed and uninitialized
// again; a barrier left initialized with a key no holder has a share of could
// never be unsealed. After a failure to store the root key or its metadata,
// this barrier can be initialized again. After a later one, in the
// distribution, a retry needs a node restart, as the error says: until then
// every initialization of this barrier answers ErrRestartRequired. Should the
// rollback itself fail, the error is a *ShamirInitRollbackError carrying both
// failures.
func (b *StorageBarrier) InitializeShamir(ctx context.Context, policy FactorPolicy) (*ShamirInitParams, error) {
	cfg := b.shamirConfig()
	if cfg == nil || b.ShamirStrategy() == nil {
		return nil, ErrShamirNotConfigured
	}
	if b.distributor == nil {
		return nil, ErrCeremonyDistributorNotConfigured
	}
	threshold := cfg.Threshold
	total := cfg.TotalShares
	if threshold < 2 || threshold > total {
		return nil, ErrShamirThresholdInvalid
	}

	exists, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrCorruptRootKey, Cause: err}
	}
	if exists {
		return nil, ErrAlreadyInitialized
	}

	// Validate the holder set BEFORE any key exists, so a short enrolment
	// fails without leaving an initialized-but-undistributed barrier behind.
	roster, err := b.distributor.PrepareRoster(ctx, DomainUnseal, threshold, policy.OrDefault(), nil)
	if err != nil {
		return nil, err
	}
	if roster.Total != total {
		return nil, &HolderCountMismatchError{Want: total, Enrolled: roster.Total}
	}

	// Generate the root key, derive the initial DEK, persist the
	// (key-material-free) Shamir envelope, and leave the barrier unsealed.
	if err := b.initializeShamirKey(ctx); err != nil {
		return nil, err
	}
	rootKey, err := b.masterKeyBuffer(ctx)
	if err != nil {
		return nil, b.rollBackAfter(ctx, err)
	}
	defer rootKey.Destroy()

	params, err := b.redistribute(ctx, DomainUnseal, rootKey, threshold, policy, nil, total)
	if err != nil {
		return nil, b.rollBackAfter(ctx, err)
	}
	return params, nil
}

// ShamirInitRollbackError is returned when a Shamir initialization failed and
// discarding what it stored failed too. The barrier may then be left
// initialized without distributed shares; an operator must clear it before
// initializing again.
type ShamirInitRollbackError struct {
	// Distribution is the error that failed the initialization: storing the
	// root key or its metadata, or distributing the shares.
	Distribution error
	// Rollback is the error that failed discarding what was stored.
	Rollback error
}

// Error returns a human-readable description.
func (e *ShamirInitRollbackError) Error() string {
	return "qrdb/seal: shamir initialization failed (" + e.Distribution.Error() +
		") and what it stored could not be discarded: " + e.Rollback.Error()
}

// Unwrap returns both failures, so errors.Is and errors.As match either.
func (e *ShamirInitRollbackError) Unwrap() []error {
	return []error{e.Distribution, e.Rollback}
}

// undoShamirKeyTimeout bounds the store calls that withdraw a Shamir root key
// after its initialization failed.
const undoShamirKeyTimeout = 30 * time.Second

// undoShamirKey withdraws the root key blob of a Shamir initialization that
// cause failed while storing the key or, with metadataTried set, its metadata.
// No holder has a share of that key, so a barrier left holding it could never
// be unsealed or initialized again. It returns cause, or a
// *ShamirInitRollbackError when the store could not be cleared.
//
// The key write may have failed, reached the store all the same, or lost to
// another initializer, so the root key is deleted only while it is exactly
// blob. A blob carries its own random salt, so no other initializer's equals
// it. The metadata goes first: until the root key is gone no other initializer
// can have written any.
//
// The epoch barrier is already discarded, so unlike rollbackInitialization
// this leaves the barrier ready to be initialized again without a restart. The
// caller's context may be what failed the write; the undo does not end with it.
func (b *StorageBarrier) undoShamirKey(ctx context.Context, blob []byte, metadataTried bool, cause error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoShamirKeyTimeout)
	defer cancel()

	b.activeStrategy.Store(StrategyID(""))
	b.persistedStrategyCache.Store(StrategyID(""))
	b.initializedAt.Store(time.Time{})

	var metaErr error
	if metadataTried {
		if metaErr = b.base.Delete(ctx, b.metadataPath()); isSecretNotFound(metaErr) {
			metaErr = nil
		}
	}
	deleted, keyErr := b.base.CompareAndDelete(ctx, b.config.RootKeyPath, blob)
	if err := errors.Join(keyErr, metaErr); err != nil {
		return &ShamirInitRollbackError{Distribution: cause, Rollback: err}
	}
	if deleted {
		b.uninitializedRead.Store(true)
		emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
			"deny", map[string]string{"strategy": string(StrategyShamir), "rolled_back": "true"})
	}
	return cause
}

// rollBackAfter rolls back an initialization that cause failed once the root
// key was stored. The error it returns wraps cause and says that the node must
// be restarted before the barrier is initialized again; it is a
// *ShamirInitRollbackError when the rollback failed too.
func (b *StorageBarrier) rollBackAfter(ctx context.Context, cause error) error {
	if err := b.rollbackInitialization(ctx); err != nil {
		return &ShamirInitRollbackError{Distribution: cause, Rollback: err}
	}
	return fmt.Errorf("%w; the initialization was rolled back: restart the node before initializing again", cause)
}

// rollbackInitialization returns a barrier whose initialization did not
// complete to the uninitialized state: it zeroes the in-memory keys, seals,
// forgets the strategy and initialization time, and deletes the persisted
// root key, wrapped unseal key and metadata. It marks the barrier as needing a
// restart before it is initialized again (see ErrRestartRequired).
//
// The mark is set under rootKeyRewrap, which every initialization holds from
// its check of the mark until its records are stored: one that stores while the
// root key is still there is refused for it, and a later one for the mark, so
// none stores records among the ones deleted here. The caller does not hold
// the lock; the seal and its observers run without it.
func (b *StorageBarrier) rollbackInitialization(ctx context.Context) error {
	release := b.lockRootKey()
	b.rolledBack.Store(true)
	release()
	_ = b.Seal()
	b.activeStrategy.Store(StrategyID(""))
	b.persistedStrategyCache.Store(StrategyID(""))
	b.initializedAt.Store(time.Time{})
	if err := b.DeleteRootKey(ctx); err != nil {
		return err
	}
	if err := b.base.Delete(ctx, b.metadataPath()); err != nil && !isSecretNotFound(err) {
		return err
	}
	b.uninitializedRead.Store(true)
	emitAudit(b.config.AuditLogger, "initialize", "barrier", b.config.RootKeyPath,
		"deny", map[string]string{"strategy": string(StrategyShamir), "rolled_back": "true"})
	return nil
}

// masterKeyBuffer copies the in-memory root key of an unsealed barrier into
// protected memory the caller must destroy.
func (b *StorageBarrier) masterKeyBuffer(ctx context.Context) (*secure.Buffer, error) {
	raw, err := b.GetMasterKey(ctx)
	if err != nil {
		return nil, err
	}
	// NewBufferFromBytes wipes raw.
	return secure.NewBufferFromBytes(raw)
}

// combineProtected indirects shamir.CombineProtected so a test can record the
// address of the enclave a quorum reconstructs its key into, and prove that the
// AEADProvider is handed those locked pages rather than a copy of them
// (go-qrdb#145). Production behavior is unchanged — this is a direct copy of the
// function value.
var combineProtected = shamir.CombineProtected

// Compile-time interface check.
var _ ShareSplitter = (*shamirShareSplitter)(nil)

// shamirShareSplitter implements ShareSplitter using go-quicraft's Shamir
// library.
type shamirShareSplitter struct{}

// NewShamirShareSplitter creates a ShareSplitter.
func NewShamirShareSplitter() ShareSplitter {
	return &shamirShareSplitter{}
}

// SplitProtected divides the secret into threshold-of-total Shamir shares whose
// values live in protected memory. The caller owns the returned shares and MUST
// Destroy every one of them, including on its own error paths — each is one
// mlock'd allocation charged against the kernel's RLIMIT_MEMLOCK ceiling, but
// NOT against server.secure_memory_budget_mib: the same BOUNDED EXCEPTION
// documented on SubmitHolderShare's NewProtectedShare call applies here, and
// this call site is reached only from barrier initialization, an SO/operator-
// driven, one-time-per-ceremony path with total bounded by the M-of-N the
// operator configures.
//
// go-quicraft v0.9.0-alpha removed the string-returning Split interface this
// once had to satisfy: splitting into locked memory only to copy each value
// back into an immortal heap string defeated the protection, which is why the
// SA1019 residue this replaces existed (go-quicraft #35/#37).
func (s *shamirShareSplitter) SplitProtected(secret []byte, threshold, total int) ([]*shamir.ProtectedShare, error) {
	shares, err := shamir.SplitProtected(secret, threshold, total)
	if err != nil {
		return nil, &ShamirError{Sentinel: ErrShamirSplitFailed, Cause: err}
	}
	return shares, nil
}
