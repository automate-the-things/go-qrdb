// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package seal

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCredentialKind_String(t *testing.T) {
	tests := map[CredentialKind]string{
		CredentialNone:       "none",
		CredentialPassphrase: "passphrase",
		CredentialShares:     "shares",
		CredentialKind(99):   "unknown",
	}
	for kind, want := range tests {
		require.Equal(t, want, kind.String())
	}
}

func TestCustody_String(t *testing.T) {
	tests := map[Custody]string{
		CustodyNone:     "none",
		CustodyOwner:    "owner",
		CustodyPlatform: "platform",
		Custody(99):     "unknown",
	}
	for custody, want := range tests {
		require.Equal(t, want, custody.String())
	}
}

// TestNewBarrierKeyProvider_NilRegistryUsesDefault resolves the software
// strategies the default registry carries, reporting each one's terms.
func TestNewBarrierKeyProvider_NilRegistryUsesDefault(t *testing.T) {
	provider := NewBarrierKeyProvider(nil)

	tests := []struct {
		id         StrategyID
		credential CredentialKind
		custody    Custody
	}{
		{StrategyPassphrase, CredentialPassphrase, CustodyOwner},
		{StrategyNone, CredentialNone, CustodyNone},
	}
	for _, tt := range tests {
		t.Run(string(tt.id), func(t *testing.T) {
			got, err := provider.BarrierStrategy(context.Background(), BarrierKeyRequest{
				Barrier:    "tenant/acme",
				NodeID:     "local",
				StrategyID: tt.id,
			})
			require.NoError(t, err)
			require.NotNil(t, got.Strategy)
			require.Equal(t, tt.credential, got.Credential)
			require.Equal(t, tt.custody, got.Custody)
		})
	}
}

// TestBarrierKeyProvider_RegisteredStrategyGetsPlatformTerms covers a
// strategy go-qrdb does not know: the provider returns the registry's
// instance and never claims owner custody it cannot see.
func TestBarrierKeyProvider_RegisteredStrategyGetsPlatformTerms(t *testing.T) {
	const deviceHeld StrategyID = "device-held"
	want := NewNoneStrategy()
	reg := NewStrategyRegistry()
	require.NoError(t, reg.Register(deviceHeld, func() (SealingStrategy, error) {
		return want, nil
	}))

	got, err := NewBarrierKeyProvider(reg).BarrierStrategy(context.Background(), BarrierKeyRequest{StrategyID: deviceHeld})
	require.NoError(t, err)
	require.Same(t, want, got.Strategy)
	require.Equal(t, CredentialNone, got.Credential)
	require.Equal(t, CustodyPlatform, got.Custody)
}

func TestBarrierKeyProvider_UnregisteredStrategy(t *testing.T) {
	_, err := NewBarrierKeyProvider(NewStrategyRegistry()).BarrierStrategy(context.Background(), BarrierKeyRequest{StrategyID: StrategyPassphrase})

	var notRegistered *StrategyNotRegisteredError
	require.ErrorAs(t, err, &notRegistered)
}

func TestBarrierKeyProvider_FactoryError(t *testing.T) {
	const failing StrategyID = "failing"
	errFactory := errors.New("factory refused")
	reg := NewStrategyRegistry()
	require.NoError(t, reg.Register(failing, func() (SealingStrategy, error) {
		return nil, errFactory
	}))

	got, err := NewBarrierKeyProvider(reg).BarrierStrategy(context.Background(), BarrierKeyRequest{StrategyID: failing})
	require.ErrorIs(t, err, errFactory)
	require.Nil(t, got.Strategy)
}

// TestBarrierKeyProvider_DefaultRefusesKeyRef refuses a request that names a
// key reference with *KeyRefNotHonoredError, a configuration error and not a
// release decision: the default provider cannot resolve one, and a strategy it
// picked by name -- even the none strategy -- must never stand in for the key
// the reference names.
func TestBarrierKeyProvider_DefaultRefusesKeyRef(t *testing.T) {
	for _, id := range []StrategyID{StrategyNone, StrategyPassphrase} {
		got, err := NewBarrierKeyProvider(nil).BarrierStrategy(context.Background(),
			BarrierKeyRequest{Barrier: "tenant/acme", StrategyID: id, KeyRef: "kms://owner-key"})
		var notHonored *KeyRefNotHonoredError
		require.ErrorAs(t, err, &notHonored, id)
		require.Equal(t, "tenant/acme", notHonored.Barrier)
		require.Equal(t, id, notHonored.Strategy)
		_, ok := BarrierKeyOutcomeOf(err)
		require.False(t, ok, "a key reference the node cannot honor is no provider outcome")
		require.Nil(t, got.Strategy)
	}
}

// unprotectedStrategy hides every method but SealingStrategy's, so the key it
// unseals passes through ordinary memory.
type unprotectedStrategy struct{ SealingStrategy }

// TestBarrierKeyStrategy_UnprotectedRefused refuses a provider's strategy for
// a barrier with a key reference unless it keeps the key in protected memory;
// a strategy chosen by name, with no key reference, is not checked.
func TestBarrierKeyStrategy_UnprotectedRefused(t *testing.T) {
	req := BarrierKeyRequest{Barrier: "tenant/acme", NodeID: "n1", StrategyID: "kms", KeyRef: "key/acme"}

	unprotected := BarrierKeyStrategy{Strategy: unprotectedStrategy{NewNoneStrategy()}, Custody: CustodyOwner}
	err := unprotected.CheckProtected(req)
	var refused *UnprotectedStrategyError
	require.ErrorAs(t, err, &refused)
	require.ErrorIs(t, err, ErrUnprotectedStrategy)
	require.Equal(t, "tenant/acme", refused.Barrier)
	require.Equal(t, StrategyID("kms"), refused.Strategy)
	require.Contains(t, err.Error(), "tenant/acme")

	protected := BarrierKeyStrategy{Strategy: NewNoneStrategy(), Custody: CustodyOwner}
	require.NoError(t, protected.CheckProtected(req))

	byName := req
	byName.KeyRef = ""
	require.NoError(t, unprotected.CheckProtected(byName))
}

// TestBarrierKeyOutcomeOf classifies a provider's answer into the two typed
// failures, a release, or neither.
func TestBarrierKeyOutcomeOf(t *testing.T) {
	errDial := errors.New("dial tcp: connection refused")
	tests := []struct {
		name string
		err  error
		want BarrierKeyOutcome
		ok   bool
	}{
		{"released", nil, BarrierKeyReleased, true},
		{"refused", &BarrierKeyRefusedError{Barrier: "tenant/a", Reason: "pcr 7 changed"}, BarrierKeyRefused, true},
		{"wrapped refused", fmt.Errorf("strategy: %w", &BarrierKeyRefusedError{Barrier: "tenant/a"}), BarrierKeyRefused, true},
		{"unavailable", &BarrierKeyUnavailableError{Barrier: "tenant/a", Err: errDial}, BarrierKeyUnavailable, true},
		{"other", errDial, "", false},
		{"outage wrapping a refusal", &BarrierKeyUnavailableError{Barrier: "tenant/a", Err: &BarrierKeyRefusedError{Barrier: "tenant/a"}}, BarrierKeyUnavailable, true},
		{"wrapped outage wrapping a refusal", fmt.Errorf("strategy: %w", &BarrierKeyUnavailableError{Err: fmt.Errorf("upstream: %w", ErrBarrierKeyRefused)}), BarrierKeyUnavailable, true},
		{"joined refusal first", errors.Join(errDial, ErrBarrierKeyRefused, ErrBarrierKeyUnavailable), BarrierKeyRefused, true},
		// A wrapper whose Is delegates to its cause (as *errors.QRDBError's
		// does) is no outcome by itself: the outage it wraps decides, not the
		// refusal that outage's diagnostic cause is.
		{"delegating wrapper of an outage wrapping a refusal", &delegatingError{err: &BarrierKeyUnavailableError{Barrier: "tenant/a", Err: ErrBarrierKeyRefused}}, BarrierKeyUnavailable, true},
		{"delegating wrapper of a refusal wrapping an outage", &delegatingError{err: &selfRefusalError{cause: ErrBarrierKeyUnavailable}}, BarrierKeyRefused, true},
		{"own Is with an outage cause", &selfRefusalError{cause: &BarrierKeyUnavailableError{Barrier: "tenant/a"}}, BarrierKeyRefused, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := BarrierKeyOutcomeOf(tt.err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.ok, ok)
		})
	}
}

// delegatingError wraps err and, like *errors.QRDBError, answers Is with
// errors.Is on what it wraps.
type delegatingError struct{ err error }

func (w *delegatingError) Error() string        { return "wrapped: " + w.err.Error() }
func (w *delegatingError) Unwrap() error        { return w.err }
func (w *delegatingError) Is(target error) bool { return errors.Is(w.err, target) }

// selfRefusalError is a provider's own refusal type: its Is names
// ErrBarrierKeyRefused, and it wraps a diagnostic cause.
type selfRefusalError struct{ cause error }

func (e *selfRefusalError) Error() string        { return "policy refused" }
func (e *selfRefusalError) Unwrap() error        { return e.cause }
func (e *selfRefusalError) Is(target error) bool { return target == ErrBarrierKeyRefused }

// TestBarrierKeyErrors_Text keeps a provider's refusal reason, and the
// failure behind an outage, out of the error text (docs/plans/2697.md, R3);
// the outage still unwraps to its failure for the node.
func TestBarrierKeyErrors_Text(t *testing.T) {
	refused := &BarrierKeyRefusedError{Barrier: "tenant/a", Reason: "pcr 7 changed"}
	require.Contains(t, refused.Error(), "tenant/a")
	require.NotContains(t, refused.Error(), "pcr 7")
	require.NotErrorIs(t, refused, ErrBarrierKeyUnavailable)

	errDial := errors.New("dial tcp: connection refused")
	down := &BarrierKeyUnavailableError{Barrier: "tenant/a", Err: errDial}
	require.ErrorIs(t, down, errDial)
	require.NotContains(t, down.Error(), "connection refused")
	require.Equal(t, "seal: the key provider for barrier tenant/a is unavailable", down.Error())
	require.Equal(t, errDial, errors.Unwrap(down))
	require.NotErrorIs(t, down, ErrBarrierKeyRefused)
	require.Equal(t, "seal: the key provider for barrier tenant/a is unavailable", (&BarrierKeyUnavailableError{Barrier: "tenant/a"}).Error())
}
