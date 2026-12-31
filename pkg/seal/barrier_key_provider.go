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

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// BarrierKeyProvider is the seam through which one node obtains the
// SealingStrategy that seals its own key for one barrier: the node barrier, a
// tenant barrier or a database barrier. go-qrdb ships only the software
// implementation over a StrategyRegistry (NewBarrierKeyProvider); a composer
// injects hardware- or KMS-backed implementations (go-xkms) through
// WithBarrierKeyProvider. go-qrdb carries no HSM, TPM or KMS code of its own.
// Implementations must be safe for concurrent use.
type BarrierKeyProvider interface {
	// BarrierStrategy returns the strategy that seals this node's key for
	// req.Barrier, what unsealing it needs from a client, and who holds the
	// wrapping key.
	BarrierStrategy(ctx context.Context, req BarrierKeyRequest) (BarrierKeyStrategy, error)
}

// BarrierKeyRequest names one node's key for one barrier.
type BarrierKeyRequest struct {
	// Barrier is the barrier's cluster-wide name: "node", "tenant/<tenant>"
	// or "database/<tenant>/<database>" (the clusterseal.Barrier grammar).
	Barrier string
	// NodeID is the node whose key this is. Every node seals its own key.
	NodeID string
	// StrategyID is the strategy the barrier's owner chose.
	StrategyID StrategyID
	// KeyRef is the owner's opaque reference to the key that wraps this
	// node's key: one key the owner controls, or a per-node template the
	// provider resolves. go-qrdb never interprets it. Empty for the software
	// strategies.
	KeyRef string
	// Epoch is the credential epoch: 1 at init, one more per credential
	// change.
	Epoch uint64
}

// BarrierKeyStrategy is a resolved strategy and what it needs.
type BarrierKeyStrategy struct {
	// Strategy seals and unseals this node's key.
	Strategy SealingStrategy
	// Credential is what a client must supply to initialize and unseal.
	Credential CredentialKind
	// Custody is who can release the key without the owner's credential.
	Custody Custody
}

// CredentialKind is what a client must supply to initialize or unseal a
// barrier key.
type CredentialKind int

const (
	// CredentialNone needs nothing from a client: the strategy's own
	// wrapping key releases the barrier key.
	CredentialNone CredentialKind = iota
	// CredentialPassphrase needs the owner's passphrase.
	CredentialPassphrase
	// CredentialShares needs a quorum of the owner's Shamir share holders.
	CredentialShares
	// CredentialOwnerKey needs a passkey, a device or the recovery key of the
	// owner's list: the owner's client opens this node's wrapped key with it.
	CredentialOwnerKey
)

var credentialKindNames = map[CredentialKind]string{
	CredentialNone:       "none",
	CredentialPassphrase: "passphrase",
	CredentialShares:     "shares",
	CredentialOwnerKey:   "owner-key",
}

// String returns the credential kind's name, or "unknown".
func (k CredentialKind) String() string {
	if name, ok := credentialKindNames[k]; ok {
		return name
	}
	return "unknown"
}

// Custody records who can release a barrier key, and so who can unseal the
// barrier without the owner present. It states the owner's own choice: an
// owner that opts into auto-unseal hands custody to the platform, which is the
// owner's security posture to choose. A provider declares the custody of what
// it returns; go-qrdb cannot inspect a KMS key's policy, so the composer that
// injects the provider vouches for the declaration.
type Custody int

const (
	// CustodyNone means the key is not protected: the barrier is plaintext.
	CustodyNone Custody = iota
	// CustodyOwner means only the barrier's owner can release the key: its
	// passphrase, its share holders, its passkeys and devices, or a key the
	// owner controls.
	CustodyOwner
	// CustodyPlatform means the platform can release the key unattended:
	// the owner chose auto-unseal under a key the platform holds.
	CustodyPlatform
)

var custodyNames = map[Custody]string{
	CustodyNone:     "none",
	CustodyOwner:    "owner",
	CustodyPlatform: "platform",
}

// String returns the custody's name, or "unknown".
func (c Custody) String() string {
	if name, ok := custodyNames[c]; ok {
		return name
	}
	return "unknown"
}

// strategyTerms is what a built-in strategy needs and who holds its key.
type strategyTerms struct {
	credential CredentialKind
	custody    Custody
}

// builtinStrategyTerms maps the strategies go-qrdb knows to their terms.
var builtinStrategyTerms = map[StrategyID]strategyTerms{
	StrategyPassphrase:    {CredentialPassphrase, CustodyOwner},
	StrategyShamir:        {CredentialShares, CustodyOwner},
	StrategyOwnerKey:      {CredentialOwnerKey, CustodyOwner},
	StrategySystemBarrier: {CredentialNone, CustodyPlatform},
	StrategyNone:          {CredentialNone, CustodyNone},
}

// registryTerms is what the default provider reports for a strategy it does
// not know: one registered by name, typically a device-held key on the node.
// It never claims owner custody it cannot see; a composer whose strategy wraps
// under a key the owner controls injects its own provider to say so.
var registryTerms = strategyTerms{CredentialNone, CustodyPlatform}

// registryBarrierKeyProvider is the default BarrierKeyProvider: it resolves a
// strategy by name from a StrategyRegistry.
type registryBarrierKeyProvider struct {
	registry StrategyRegistry
}

// NewBarrierKeyProvider returns the default BarrierKeyProvider, which
// resolves req.StrategyID from reg and ignores NodeID and Epoch: a strategy
// built by a parameterless factory has nothing to bind them to. It resolves no
// key reference, so a request that names one is refused with
// *KeyRefNotHonoredError: a node composed without WithBarrierKeyProvider
// cannot honor a reference, which is its configuration, not a provider's
// release decision. A barrier whose owner named a key opens only on the key a
// composer's provider releases, never on a strategy chosen by name. A nil
// reg is NewDefaultStrategyRegistry. An unregistered strategy is refused with
// *StrategyNotRegisteredError.
func NewBarrierKeyProvider(reg StrategyRegistry) BarrierKeyProvider {
	if reg == nil {
		reg = NewDefaultStrategyRegistry()
	}
	return &registryBarrierKeyProvider{registry: reg}
}

// BarrierStrategy implements BarrierKeyProvider.
func (p *registryBarrierKeyProvider) BarrierStrategy(_ context.Context, req BarrierKeyRequest) (BarrierKeyStrategy, error) {
	if req.KeyRef != "" {
		return BarrierKeyStrategy{}, &KeyRefNotHonoredError{Barrier: req.Barrier, Strategy: req.StrategyID}
	}
	factory, err := p.registry.LookupFactory(req.StrategyID)
	if err != nil {
		return BarrierKeyStrategy{}, err
	}
	strategy, err := factory()
	if err != nil {
		return BarrierKeyStrategy{}, err
	}
	terms, ok := builtinStrategyTerms[req.StrategyID]
	if !ok {
		terms = registryTerms
	}
	return BarrierKeyStrategy{Strategy: strategy, Credential: terms.credential, Custody: terms.custody}, nil
}

// ProtectedSealingStrategy is a SealingStrategy whose root-key operations keep
// the key in protected memory in both directions. It aliases go-quicraft's
// ProtectedSealingStrategy.
type ProtectedSealingStrategy = quicraftseal.ProtectedSealingStrategy

// ErrBarrierKeyRefused is what errors.Is finds in a *BarrierKeyRefusedError.
var ErrBarrierKeyRefused = errors.New("seal: the key provider refused to release the barrier key")

// ErrBarrierKeyUnavailable is what errors.Is finds in a
// *BarrierKeyUnavailableError.
var ErrBarrierKeyUnavailable = errors.New("seal: the barrier key provider is unavailable")

// BarrierKeyRefusedError is a provider's answer that it will not release the
// key req.KeyRef names to this node: the provider was reached and decided, for
// example because the evidence the node presented was not accepted. The
// barrier stays sealed. A provider returns it from BarrierStrategy.
type BarrierKeyRefusedError struct {
	// Barrier is the barrier whose key was refused (BarrierKeyRequest.Barrier).
	Barrier string
	// Reason is the provider's own detail. It is for the node's log only:
	// Error leaves it out, and no status or client answer carries it.
	Reason string
}

// Error names the barrier and the refusal, never the provider's reason.
func (e *BarrierKeyRefusedError) Error() string {
	return "seal: the key provider refused to release the key of barrier " + e.Barrier
}

// Is reports ErrBarrierKeyRefused.
func (e *BarrierKeyRefusedError) Is(target error) bool { return target == ErrBarrierKeyRefused }

// BarrierKeyUnavailableError is a provider that could not be reached or could
// not answer, so nothing was decided about the key: the barrier stays sealed
// and a later request may succeed. A provider returns it from
// BarrierStrategy.
type BarrierKeyUnavailableError struct {
	// Barrier is the barrier whose key was asked for.
	Barrier string
	// Err is the failure that kept the provider from answering. May be nil.
	Err error
}

// Error names the barrier and the outage, never the failure behind it
// (docs/plans/2697.md, R3): that is the provider's diagnostic, for the node's
// log, which reads it through Unwrap.
func (e *BarrierKeyUnavailableError) Error() string {
	return "seal: the key provider for barrier " + e.Barrier + " is unavailable"
}

// Unwrap returns the failure that kept the provider from answering, for the
// node's own inspection and log.
func (e *BarrierKeyUnavailableError) Unwrap() error { return e.Err }

// Is reports ErrBarrierKeyUnavailable.
func (e *BarrierKeyUnavailableError) Is(target error) bool { return target == ErrBarrierKeyUnavailable }

// BarrierKeyOutcome is how one request to a BarrierKeyProvider ended, as a
// barrier's status reports it.
type BarrierKeyOutcome string

const (
	// BarrierKeyReleased means the provider returned the strategy.
	BarrierKeyReleased BarrierKeyOutcome = "released"
	// BarrierKeyRefused means the provider refused (*BarrierKeyRefusedError).
	BarrierKeyRefused BarrierKeyOutcome = "refused"
	// BarrierKeyUnavailable means the provider could not answer
	// (*BarrierKeyUnavailableError).
	BarrierKeyUnavailable BarrierKeyOutcome = "unavailable"
)

// BarrierKeyOutcomeOf classifies what BarrierStrategy returned: nil is
// BarrierKeyReleased, an error that is ErrBarrierKeyRefused or
// ErrBarrierKeyUnavailable is that outcome, and any other error is none of
// them (ok false). The outermost outcome in err's chain decides: an outage
// whose cause is a refusal is an outage.
func BarrierKeyOutcomeOf(err error) (outcome BarrierKeyOutcome, ok bool) {
	if err == nil {
		return BarrierKeyReleased, true
	}
	return outermostKeyOutcome(err)
}

// outermostKeyOutcome walks err's chain from the outside in, depth first,
// and returns the first outcome an error in it is by itself (keyOutcomeAt):
// an outage wrapping a refusal is an outage, a refusal wrapping an outage a
// refusal.
func outermostKeyOutcome(err error) (BarrierKeyOutcome, bool) {
	if err == nil {
		return "", false
	}
	if outcome, ok := keyOutcomeAt(err); ok {
		return outcome, true
	}
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range u.Unwrap() {
			if outcome, ok := outermostKeyOutcome(e); ok {
				return outcome, true
			}
		}
		return "", false
	}
	return outermostKeyOutcome(errors.Unwrap(err))
}

// keyOutcomeAt reports the outcome err is at its own level of a chain, not
// through what it wraps: a *BarrierKeyRefusedError or a
// *BarrierKeyUnavailableError, one of the two sentinels, or an error whose
// own Is method reports a sentinel that nothing it wraps carries. A wrapper
// whose Is delegates to its cause (a *errors.QRDBError) reports whatever its
// cause carries -- an outage's diagnostic refusal included -- so a sentinel
// its wrapped chain also carries is left for the walk to find where it is.
// pkg/api/errclass reads a chain's outermost outcome the same way.
func keyOutcomeAt(err error) (BarrierKeyOutcome, bool) {
	switch {
	case isLeafOf[*BarrierKeyRefusedError](err):
		return BarrierKeyRefused, true
	case isLeafOf[*BarrierKeyUnavailableError](err):
		return BarrierKeyUnavailable, true
	}
	// errors.Is matches err itself (the sentinel, or err's own Is method)
	// or something err wraps; when nothing err wraps carries the sentinel,
	// the match is err's own.
	switch {
	case errors.Is(err, ErrBarrierKeyUnavailable) && !wrapsSentinel(err, ErrBarrierKeyUnavailable):
		return BarrierKeyUnavailable, true
	case errors.Is(err, ErrBarrierKeyRefused) && !wrapsSentinel(err, ErrBarrierKeyRefused):
		return BarrierKeyRefused, true
	}
	return "", false
}

// wrapsSentinel reports whether an error err wraps (not err itself) is, or
// wraps, sentinel.
func wrapsSentinel(err, sentinel error) bool {
	if u, ok := err.(interface{ Unwrap() error }); ok {
		return errors.Is(u.Unwrap(), sentinel)
	}
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		for _, e := range u.Unwrap() {
			if errors.Is(e, sentinel) {
				return true
			}
		}
	}
	return false
}

// isLeafOf reports whether err is itself a T, not merely something that wraps
// one: errors.As returns the first T in err's chain, which is err only when
// err is a T.
func isLeafOf[T error](err error) bool {
	var leaf T
	return errors.As(err, &leaf) && any(leaf) == any(err)
}

// ErrUnprotectedStrategy is what errors.Is finds in an
// *UnprotectedStrategyError.
var ErrUnprotectedStrategy = errors.New("seal: a key provider's strategy must keep the key in protected memory")

// UnprotectedStrategyError refuses a strategy a provider returned for a
// barrier with a key reference that does not implement
// ProtectedSealingStrategy: the key it releases would pass through ordinary
// memory.
type UnprotectedStrategyError struct {
	Barrier  string
	Strategy StrategyID
}

// Error names the barrier and the strategy.
func (e *UnprotectedStrategyError) Error() string {
	return "seal: strategy " + string(e.Strategy) + " for barrier " + e.Barrier +
		" does not keep the key in protected memory (ProtectedSealingStrategy)"
}

// Is reports ErrUnprotectedStrategy.
func (e *UnprotectedStrategyError) Is(target error) bool { return target == ErrUnprotectedStrategy }

// CheckProtected refuses s for req when req names a key reference and
// s.Strategy does not implement ProtectedSealingStrategy, with
// *UnprotectedStrategyError: the key a provider releases stays in protected
// memory. A request without a key reference is a strategy chosen by name
// (the software strategies) and is not checked.
func (s BarrierKeyStrategy) CheckProtected(req BarrierKeyRequest) error {
	if req.KeyRef == "" {
		return nil
	}
	if _, ok := s.Strategy.(ProtectedSealingStrategy); ok {
		return nil
	}
	return &UnprotectedStrategyError{Barrier: req.Barrier, Strategy: req.StrategyID}
}

// ErrKeyRefNotHonored is what errors.Is finds in a *KeyRefNotHonoredError.
var ErrKeyRefNotHonored = errors.New("seal: a built-in strategy is bound to no key reference")

// KeyRefNotHonoredError refuses a key reference where nothing can honor it:
// paired with a strategy that go-qrdb builds itself (passphrase, Shamir, the
// system barrier, none), none of which is bound to a reference; asked of the
// default provider (NewBarrierKeyProvider), which resolves none; or resolved
// to a strategy that takes a credential from a caller. The barrier would
// otherwise open without the key the owner named. It is a configuration
// error, not a provider outcome: nothing is registered or claimed, and a
// barrier's status keeps its last provider outcome.
type KeyRefNotHonoredError struct {
	Barrier  string
	Strategy StrategyID
}

// Error names the barrier and the strategy, never the reference.
func (e *KeyRefNotHonoredError) Error() string {
	return "seal: strategy " + string(e.Strategy) + " for barrier " + e.Barrier +
		" is not bound to a key reference; only an injected key provider's strategy honors one"
}

// Is reports ErrKeyRefNotHonored.
func (e *KeyRefNotHonoredError) Is(target error) bool { return target == ErrKeyRefNotHonored }

// CheckKeyRef refuses a non-empty keyRef paired with a built-in strategy
// (passphrase, Shamir, the system barrier, none) with *KeyRefNotHonoredError.
// Any other pairing is nil: a strategy a provider resolves for the reference
// is the only one that can honor it.
func CheckKeyRef(barrier string, id StrategyID, keyRef string) error {
	if keyRef == "" {
		return nil
	}
	if _, builtin := builtinStrategyTerms[id]; !builtin {
		return nil
	}
	return &KeyRefNotHonoredError{Barrier: barrier, Strategy: id}
}
