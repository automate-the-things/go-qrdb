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

package protection

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Algorithm is one algorithm by name, its class and the parameters it is used
// with. Lengths are in bytes. A parameter the algorithm does not have, or that
// this node does not know, is zero.
type Algorithm struct {
	// Name is the algorithm's name, such as "AES-256-GCM".
	Name string `json:"name"`

	// Class is the class of the algorithm's public-key part. "none" means it
	// has none, which is no weakness. Empty means go-qrdb has no class for an
	// algorithm of this name.
	Class keydelivery.AlgorithmClass `json:"class,omitempty"`

	// KeyLength is a cipher's key length, or the length of the key a
	// derivation function derives.
	KeyLength int `json:"key_length,omitempty"`

	// NonceLength is a cipher's nonce length.
	NonceLength int `json:"nonce_length,omitempty"`

	// TagLength is a cipher's authentication tag length.
	TagLength int `json:"tag_length,omitempty"`

	// MessageLimit is how many messages are encrypted under one key before
	// the next is refused; -1 means they are not counted.
	MessageLimit int64 `json:"message_limit,omitempty"`

	// SaltLength is a derivation function's salt length.
	SaltLength int `json:"salt_length,omitempty"`

	// Iterations is how many passes a passphrase derivation makes.
	Iterations int `json:"iterations,omitempty"`

	// MemoryKiB is the memory a passphrase derivation uses.
	MemoryKiB uint32 `json:"memory_kib,omitempty"`

	// Threads is a passphrase derivation's degree of parallelism.
	Threads uint8 `json:"threads,omitempty"`

	// Threshold is how many shares of a secret split open it.
	Threshold int `json:"threshold,omitempty"`

	// Shares is how many shares a secret split made.
	Shares int `json:"shares,omitempty"`
}

const (
	aes128GCM         = "AES-128-GCM"
	aes192GCM         = "AES-192-GCM"
	aes256GCM         = "AES-256-GCM"
	chacha20Poly1305  = "ChaCha20-Poly1305"
	xchacha20Poly1305 = "XChaCha20-Poly1305"

	hkdfSHA256   = "HKDF-SHA-256"
	argon2id     = "Argon2id"
	pbkdf2SHA256 = "PBKDF2-SHA-256"
	shamirSplit  = "Shamir"

	// tagLength is the tag length of every cipher seal.SymmetricAlgorithm
	// names.
	tagLength = 16
)

// algorithmClasses is the class of each algorithm go-qrdb names in a report.
var algorithmClasses = map[string]keydelivery.AlgorithmClass{
	aes128GCM:         keydelivery.ClassNone,
	aes192GCM:         keydelivery.ClassNone,
	aes256GCM:         keydelivery.ClassNone,
	chacha20Poly1305:  keydelivery.ClassNone,
	xchacha20Poly1305: keydelivery.ClassNone,
	hkdfSHA256:        keydelivery.ClassNone,
	argon2id:          keydelivery.ClassNone,
	pbkdf2SHA256:      keydelivery.ClassNone,
	shamirSplit:       keydelivery.ClassNone,

	keydelivery.KEMP256:           keydelivery.ClassClassical,
	keydelivery.KEMP384:           keydelivery.ClassClassical,
	keydelivery.KEMX25519:         keydelivery.ClassClassical,
	keydelivery.KEMMLKEM768X25519: keydelivery.ClassHybrid,
	keydelivery.KEMMLKEM768P256:   keydelivery.ClassHybrid,
	keydelivery.KEMMLKEM1024P384:  keydelivery.ClassHybrid,
	keydelivery.KEMMLKEM768:       keydelivery.ClassPostQuantum,
	keydelivery.KEMMLKEM1024:      keydelivery.ClassPostQuantum,
}

// barrierLookup finds this node's live barriers. *seal.BarrierRegistry
// satisfies it.
type barrierLookup interface {
	SystemBarrier() *seal.StorageBarrier
	GetTenant(tenantID string) (*seal.TenantBarrier, error)
}

// addAlgorithms states in out the algorithms of the barrier out describes:
// tenantID's own, or the node barrier for an empty tenantID. It states none
// for a barrier this node does not have, and none when the barrier's strategy
// is no longer the one out names: a change of strategy landed in between. What
// a ctx that ends leaves unread is left out too: the caller checks ctx before
// it returns the report.
func (r *Reporter) addAlgorithms(ctx context.Context, out *BarrierProtection, tenantID string) error {
	if r.Barriers == nil {
		return nil
	}
	node := r.Barriers.SystemBarrier()
	barrier, scope := node, ceremony.ScopeSystem
	if tenantID != "" {
		own, err := r.Barriers.GetTenant(tenantID)
		if errors.Is(err, seal.ErrTenantNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		barrier, scope = own.Barrier(), ceremony.ScopeTenant(tenantID)
	}
	if barrier.Status().Strategy != out.Strategy {
		return nil
	}
	data := dataAlgorithms(ctx, barrier)
	if data == nil {
		// Without a cipher there is no root key, or none go-qrdb can open.
		return nil
	}
	out.Cipher, out.KeyDerivation = &data[0], &data[1]
	out.SealAlgorithms = sealAlgorithms(ctx, barrier, node, out.Strategy, scope)
	return nil
}

// dataAlgorithms is the cipher barrier encrypts new values with, then the
// function that derives the cipher's key from the barrier's root key; nil
// when the barrier names no cipher of its own.
func dataAlgorithms(ctx context.Context, barrier *seal.StorageBarrier) []Algorithm {
	id, messageLimit, ok := barrier.CipherParameters(ctx)
	if !ok {
		return nil
	}
	encryption := cipherAlgorithm(id)
	encryption.MessageLimit = messageLimit
	derivation := named(hkdfSHA256)
	derivation.KeyLength = id.KeySize()
	if sealed := sealedRootKey(ctx, barrier); sealed != nil {
		derivation.SaltLength = len(sealed.Salt)
	}
	return []Algorithm{encryption, derivation}
}

// sealedRootKey is barrier's sealed root key: the one this process loaded, or
// before it loaded any the stored one. Nil when there is none to read.
func sealedRootKey(ctx context.Context, barrier *seal.StorageBarrier) *seal.SealedRootKey {
	if sealed := barrier.EpochBarrier().SealedRootKeyData(); sealed != nil {
		return sealed
	}
	return storedRootKey(ctx, barrier)
}

// storedRootKey is barrier's sealed root key as its storage has it, which a
// sealed barrier can read too.
func storedRootKey(ctx context.Context, barrier *seal.StorageBarrier) *seal.SealedRootKey {
	blob, err := barrier.ExportSealedBlob(ctx)
	if err != nil {
		return nil
	}
	var sealed seal.SealedRootKey
	if err := json.Unmarshal(blob, &sealed); err != nil {
		return nil
	}
	return &sealed
}

// strategyRecovery is the active strategy of a barrier its recovery quorum
// opened. It seals no root key.
const strategyRecovery seal.StrategyID = "recovery"

// sealAlgorithms is what seals barrier's root key, in the order they are
// applied when it opens. strategy is the one the report names: the strategy
// the sealed root key records, or that of a recovery, which leaves the root
// key sealed as it was. It is nil for a strategy go-qrdb does not implement,
// whose algorithms it does not know, and without a sealed root key of that
// strategy to read: what is configured may not be what sealed it. scope is the
// one barrier's share holders are enrolled in.
func sealAlgorithms(ctx context.Context, barrier, node *seal.StorageBarrier, strategy seal.StrategyID, scope ceremony.BarrierScope) []Algorithm {
	of := func(sealed *seal.SealedRootKey) bool {
		return sealed != nil && (sealed.Strategy == strategy || strategy == strategyRecovery)
	}
	sealed := sealedRootKey(ctx, barrier)
	if !of(sealed) {
		// A migration stores the new sealed root key and leaves the loaded
		// one as it was.
		if sealed = storedRootKey(ctx, barrier); !of(sealed) {
			return nil
		}
	}
	switch sealed.Strategy {
	case seal.StrategyPassphrase:
		if len(sealed.Metadata) == 0 {
			return nil // it names no derivation function
		}
		return []Algorithm{passphraseDerivation(barrier, seal.KDFVersion(sealed.Metadata[0])), cipherAlgorithm(seal.AlgAES256GCM)}
	case seal.StrategyShamir:
		return append(shareAlgorithms(ctx, barrier, scope), cipherAlgorithm(seal.AlgAES256GCM))
	case seal.StrategySystemBarrier:
		// The node barrier encrypts the root key as it does any value.
		data := dataAlgorithms(ctx, node)
		if data == nil {
			return nil
		}
		return []Algorithm{data[1], data[0]}
	}
	return nil
}

// shareAlgorithms are the suites that carried the shares of the key wrapping
// barrier's root key to their holders, then the split of that key, with its
// numbers as the holder roster stored beside the wrapped key has them. The
// numbers this node is configured with may not be those the split was made
// with, so a roster that cannot be read leaves them out.
func shareAlgorithms(ctx context.Context, barrier *seal.StorageBarrier, scope ceremony.BarrierScope) []Algorithm {
	split := named(shamirSplit)
	roster, _, err := barrier.HolderRoster(ctx, seal.DomainUnseal)
	if err != nil {
		return []Algorithm{split}
	}
	split.Threshold, split.Shares = roster.Threshold, roster.Total
	return append(shareSuites(ctx, barrier, scope, roster), split)
}

// shareSuites are the HPKE suites the share envelopes of roster's distribution
// were sealed with, each once and ordered by name. An envelope is sealed with
// the suite of its holder's enrolment. The roster does not name it; the
// holder's record does, and the two are of one enrolment when they have the
// same certificate. The records are encrypted by barrier, so a sealed barrier
// leaves the suites out. So does a holder without such a record here, as when
// the holders enrolled before the barrier was on this node: some of the suites
// would read as all of them.
func shareSuites(ctx context.Context, barrier *seal.StorageBarrier, scope ceremony.BarrierScope, roster *seal.HolderRoster) []Algorithm {
	officers, err := ceremony.NewScopedOfficerRegistry(barrier, scope)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(roster.Holders))
	for i := range roster.Holders {
		holder := &roster.Holders[i]
		officer, err := officers.Load(ctx, holder.Username)
		if err != nil || officer.CertThumbprint != holder.CertThumbprint {
			return nil
		}
		names = append(names, officer.EncryptionKEM)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	suites := make([]Algorithm, len(names), len(names)+2)
	for i, name := range names {
		suites[i] = named(name)
	}
	return suites
}

// passphraseDerivation is the function that derives the key wrapping
// barrier's root key from its passphrase; version is the function the sealed
// root key records. It does not record the costs, which only the strategy has.
// They are those the key was wrapped with when the strategy is set up for the
// recorded function and has sealed or opened the key, so a barrier that is
// sealed, or that a recovery opened, leaves them out. The salt length is left out always: the one the strategy is
// set up with is not the one it wraps with.
func passphraseDerivation(barrier *seal.StorageBarrier, version seal.KDFVersion) Algorithm {
	derivation := named(derivationName(version))
	// IsSealed is read first: an unseal installs its strategy before it opens
	// the barrier.
	open := !barrier.IsSealed() && barrier.ActiveStrategy() == seal.StrategyPassphrase
	strategy, ok := barrier.Strategies()[seal.StrategyPassphrase].(seal.KDFDescriber)
	if !open || !ok || version != strategy.KDFVersion() {
		return derivation
	}
	params := strategy.KDFParams()
	derivation.KeyLength = int(params.KeyLen)
	switch version {
	case seal.KDFArgon2id:
		derivation.Iterations = int(params.Time)
		derivation.MemoryKiB = params.Memory
		derivation.Threads = params.Threads
	case seal.KDFPbkdf2SHA256:
		derivation.Iterations = params.Iterations
	}
	return derivation
}

// derivationName names a passphrase derivation function; one go-qrdb does not
// know is named by its number.
func derivationName(version seal.KDFVersion) string {
	switch version {
	case seal.KDFArgon2id:
		return argon2id
	case seal.KDFPbkdf2SHA256:
		return pbkdf2SHA256
	}
	return "KDF version " + strconv.Itoa(int(version))
}

// cipherAlgorithm is a cipher with its lengths.
func cipherAlgorithm(id seal.SymmetricAlgorithm) Algorithm {
	out := named(id.String())
	out.KeyLength, out.NonceLength, out.TagLength = id.KeySize(), id.NonceSize(), tagLength
	return out
}

// named is the algorithm of that name with its class, if go-qrdb has one.
func named(name string) Algorithm {
	return Algorithm{Name: name, Class: algorithmClasses[name]}
}
