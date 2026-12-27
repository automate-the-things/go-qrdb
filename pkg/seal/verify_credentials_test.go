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
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

// newVerifyBarrier returns an initialized, unsealed barrier over backend
// whose deferred strategy checks the credential it is handed, so a wrong
// passphrase is actually refused rather than accepted by a bound strategy.
func newVerifyBarrier(t *testing.T, backend StorageBackend, pass string) *StorageBarrier {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), backend,
		BarrierConfig{RootKeyPath: "verify/root-key"}, NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(context.Background(), MustCredentials(context.Background(), []byte(pass))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

func TestStorageBarrier_VerifyCredentials(t *testing.T) {
	parallelUnderFIPS(t)
	const pass = "verify-credentials-pass"
	errBackend := errors.New("backend read failed")

	tests := []struct {
		name    string
		creds   string
		prepare func(t *testing.T, b *StorageBarrier, fb *failingBackend)
		want    error
	}{
		{name: "matching credentials", creds: pass},
		{name: "wrong credentials", creds: "not-the-pass", want: ErrCredentialMismatch},
		{
			name:  "sealed",
			creds: pass,
			prepare: func(t *testing.T, b *StorageBarrier, _ *failingBackend) {
				if err := b.Seal(); err != nil {
					t.Fatalf("Seal: %v", err)
				}
			},
			want: ErrSealed,
		},
		{
			name:  "root key absent",
			creds: pass,
			prepare: func(t *testing.T, b *StorageBarrier, fb *failingBackend) {
				if err := fb.inner.Delete(context.Background(), b.config.RootKeyPath); err != nil {
					t.Fatalf("Delete: %v", err)
				}
			},
			want: ErrNotInitialized,
		},
		{
			name:  "backend read error",
			creds: pass,
			prepare: func(_ *testing.T, _ *StorageBarrier, fb *failingBackend) {
				fb.getErr = errBackend
			},
			want: errBackend,
		},
		{
			name:  "corrupt root key blob",
			creds: pass,
			prepare: func(t *testing.T, b *StorageBarrier, fb *failingBackend) {
				if err := fb.inner.Put(context.Background(), b.config.RootKeyPath, []byte("{not json")); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			want: ErrCorruptRootKey,
		},
		{
			name:  "unregistered strategy",
			creds: pass,
			prepare: func(t *testing.T, b *StorageBarrier, fb *failingBackend) {
				ctx := context.Background()
				blob, err := fb.inner.Get(ctx, b.config.RootKeyPath)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				var sealed SealedRootKey
				if err := json.Unmarshal(blob, &sealed); err != nil {
					t.Fatalf("Unmarshal: %v", err)
				}
				sealed.Strategy = StrategyID("unregistered-strategy")
				blob, err = json.Marshal(&sealed)
				if err != nil {
					t.Fatalf("Marshal: %v", err)
				}
				if err := fb.inner.Put(ctx, b.config.RootKeyPath, blob); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			want: ErrStrategyNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fb := newFailingBackend()
			b := newVerifyBarrier(t, fb, pass)
			if tc.prepare != nil {
				tc.prepare(t, b, fb)
			}
			creds := MustCredentials(context.Background(), []byte(tc.creds))
			defer DestroyCredentials(creds)

			err := b.VerifyCredentials(context.Background(), creds)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("VerifyCredentials = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("VerifyCredentials = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestStorageBarrier_VerifyCredentialsWithStrategy pins that the check uses
// the caller's strategy, not the registered one: a same-ID strategy whose key
// cannot unwrap the persisted root key is refused, even though the
// registered strategy would pass, and the barrier stays unsealed.
func TestStorageBarrier_VerifyCredentialsWithStrategy(t *testing.T) {
	ctx := context.Background()
	registered := newMockHSMStrategy(t, "verify-hsm")
	b, err := NewStorageBarrier(testLogger(), NewMemoryBackend(),
		BarrierConfig{RootKeyPath: "verify/root-key"}, registered)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	tests := []struct {
		name     string
		strategy SealingStrategy
		want     error
	}{
		{name: "registered strategy", strategy: registered},
		{name: "same-ID strategy with another key", strategy: newMockHSMStrategy(t, "verify-hsm"), want: ErrUnsealFailed},
		{name: "strategy with another ID", strategy: newMockHSMStrategy(t, "other-hsm"), want: ErrCredentialMismatch},
		{name: "no strategy", want: ErrStrategyNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := b.VerifyCredentialsWithStrategy(ctx, tc.strategy, Credentials{})
			if tc.want == nil {
				if err != nil {
					t.Fatalf("VerifyCredentialsWithStrategy = %v, want nil", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("VerifyCredentialsWithStrategy = %v, want %v", err, tc.want)
			}
			if b.IsSealed() {
				t.Fatal("barrier sealed after VerifyCredentialsWithStrategy")
			}
		})
	}
	if err := b.VerifyCredentials(ctx, Credentials{}); err != nil {
		t.Fatalf("VerifyCredentials with the registered strategy = %v, want nil", err)
	}
}

// TestStorageBarrier_VerifyCredentials_StrategyNone pins the plaintext rule:
// an open none barrier holds no root key and takes no secret, so there is
// nothing to compare and the check passes; a non-none strategy still fails
// the ID check, and a sealed none barrier is still ErrSealed.
func TestStorageBarrier_VerifyCredentials_StrategyNone(t *testing.T) {
	ctx := context.Background()
	b, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{
		RootKeyPath:     "verify/none-root-key",
		PreferenceOrder: []StrategyID{StrategyNone},
	}, NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(ctx, Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	if err := b.VerifyCredentials(ctx, Credentials{}); err != nil {
		t.Fatalf("VerifyCredentials on an open none barrier = %v, want nil", err)
	}
	if err := b.VerifyCredentialsWithStrategy(ctx, NewNoneStrategy(), Credentials{}); err != nil {
		t.Fatalf("VerifyCredentialsWithStrategy(none) = %v, want nil", err)
	}
	passphrase, _, _ := tunedPassphraseStrategy(t, "a-passphrase-for-none")
	err = b.VerifyCredentialsWithStrategy(ctx, passphrase, Credentials{})
	if !errors.Is(err, ErrCredentialMismatch) {
		t.Fatalf("VerifyCredentialsWithStrategy(passphrase) = %v, want ErrCredentialMismatch", err)
	}
	if b.IsSealed() {
		t.Fatal("barrier sealed after VerifyCredentials")
	}

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.VerifyCredentials(ctx, Credentials{}); !errors.Is(err, ErrSealed) {
		t.Fatalf("VerifyCredentials on a sealed none barrier = %v, want ErrSealed", err)
	}
}

// unsealFaultStrategy is the barrier's own software strategy with its
// UnsealRootKey answer replaced once armed: fail returns the error an
// enclave-open failure surfaces (a wrapped cause, not a refusal), and other
// returns a well-formed key that is not the barrier's.
type unsealFaultStrategy struct {
	SealingStrategy
	fail  error
	other bool
}

func (s *unsealFaultStrategy) UnsealRootKey(ctx context.Context, sealed *SealedRootKey, creds Credentials) ([]byte, error) {
	if s.fail != nil {
		return nil, s.fail
	}
	key, err := s.SealingStrategy.UnsealRootKey(ctx, sealed, creds)
	if err != nil || !s.other {
		return key, err
	}
	for i := range key {
		key[i] ^= 0xff
	}
	return key, nil
}

func TestStorageBarrier_VerifyCredentials_UnsealFailureIsNotMismatch(t *testing.T) {
	parallelUnderFIPS(t)
	const pass = "verify-unseal-pass"
	errEnclave := errors.New("enclave: open sealed buffer failed")
	ctx := context.Background()

	newBarrier := func(t *testing.T) (*StorageBarrier, *unsealFaultStrategy) {
		t.Helper()
		strategy := &unsealFaultStrategy{SealingStrategy: NewDeferredSoftwareStrategy()}
		b, err := NewStorageBarrier(testLogger(), NewMemoryBackend(),
			BarrierConfig{RootKeyPath: "verify/unseal-root-key"}, strategy)
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		if err := b.Initialize(ctx, MustCredentials(ctx, []byte(pass))); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		return b, strategy
	}
	verify := func(t *testing.T, b *StorageBarrier, secret string) error {
		t.Helper()
		creds := MustCredentials(ctx, []byte(secret))
		defer DestroyCredentials(creds)
		return b.VerifyCredentials(ctx, creds)
	}

	t.Run("wrong passphrase is a mismatch", func(t *testing.T) {
		b, _ := newBarrier(t)
		err := verify(t, b, "not-the-pass")
		if !errors.Is(err, ErrCredentialMismatch) || errors.Is(err, ErrUnsealFailed) {
			t.Fatalf("VerifyCredentials = %v, want ErrCredentialMismatch and not ErrUnsealFailed", err)
		}
	})

	t.Run("strategy unseal failure is ErrUnsealFailed", func(t *testing.T) {
		b, strategy := newBarrier(t)
		strategy.fail = fmt.Errorf("software strategy: %w", errEnclave)
		err := verify(t, b, pass)
		if !errors.Is(err, ErrUnsealFailed) {
			t.Fatalf("VerifyCredentials = %v, want ErrUnsealFailed", err)
		}
		if errors.Is(err, ErrCredentialMismatch) {
			t.Fatalf("VerifyCredentials = %v, must not be ErrCredentialMismatch", err)
		}
		var ue *UnsealError
		if !errors.As(err, &ue) {
			t.Fatalf("VerifyCredentials = %T, want *UnsealError", err)
		}
		if ue.Strategy != string(strategy.ID()) {
			t.Fatalf("UnsealError.Strategy = %q, want %q", ue.Strategy, strategy.ID())
		}
		if !errors.Is(err, errEnclave) {
			t.Fatalf("VerifyCredentials = %v, want it to wrap the enclave cause", err)
		}
	})

	t.Run("credential opening to a different key is a mismatch", func(t *testing.T) {
		b, strategy := newBarrier(t)
		strategy.other = true
		err := verify(t, b, pass)
		if !errors.Is(err, ErrCredentialMismatch) || errors.Is(err, ErrUnsealFailed) {
			t.Fatalf("VerifyCredentials = %v, want ErrCredentialMismatch and not ErrUnsealFailed", err)
		}
	})
}

// An empty credential is a wrong credential: the software strategy refuses
// it with go-quicraft's ErrEmptyCredentials, which VerifyCredentials reports
// as a mismatch, not as a failure to run the unseal.
func TestStorageBarrier_VerifyCredentials_EmptyCredentialIsMismatch(t *testing.T) {
	parallelUnderFIPS(t)
	b := newVerifyBarrier(t, newFailingBackend(), "verify-credentials-pass")
	err := b.VerifyCredentials(context.Background(), Credentials{})
	if !errors.Is(err, ErrCredentialMismatch) || errors.Is(err, ErrUnsealFailed) {
		t.Fatalf("VerifyCredentials(empty) = %v, want ErrCredentialMismatch and not ErrUnsealFailed", err)
	}
}

func TestStorageBarrier_CeremonyDistributor(t *testing.T) {
	parallelUnderFIPS(t)
	b := newVerifyBarrier(t, NewMemoryBackend(), "distributor-pass")
	if got := b.CeremonyDistributor(); got != nil {
		t.Fatalf("CeremonyDistributor before Set = %v, want nil", got)
	}
	d := &captureDistributor{}
	b.SetCeremonyDistributor(d)
	if got := b.CeremonyDistributor(); got != d {
		t.Fatalf("CeremonyDistributor = %v, want the installed distributor", got)
	}
}

func TestTenantBarrier_CompareAndDelete(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	tb := newInitializedTenantBarrier(t, "cad", NewMemoryBackend())
	kv, err := NewTenantBarrierKVStore(tb)
	if err != nil {
		t.Fatalf("NewTenantBarrierKVStore: %v", err)
	}
	store, ok := kv.(guardedDeleteBackend)
	if !ok {
		t.Fatalf("tenant kvstore %T has no guarded delete", kv)
	}

	tests := []struct {
		name string
		del  func(key string, expected []byte) (bool, error)
	}{
		{name: "tenant barrier", del: func(k string, e []byte) (bool, error) { return tb.CompareAndDelete(ctx, k, e) }},
		{name: "kvstore wrapper", del: func(k string, e []byte) (bool, error) { return store.CompareAndDelete(ctx, k, e) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			key := "cad/" + tc.name
			if err := tb.Put(ctx, key, []byte("v1")); err != nil {
				t.Fatalf("Put: %v", err)
			}
			if ok, err := tc.del(key, []byte("other")); err != nil || ok {
				t.Fatalf("CompareAndDelete(mismatch) = (%v, %v), want (false, nil)", ok, err)
			}
			if ok, err := tc.del(key, []byte("v1")); err != nil || !ok {
				t.Fatalf("CompareAndDelete(match) = (%v, %v), want (true, nil)", ok, err)
			}
			if ok, err := tc.del(key, []byte("v1")); err != nil || ok {
				t.Fatalf("CompareAndDelete(absent) = (%v, %v), want (false, nil)", ok, err)
			}
		})
	}

	if err := tb.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := store.CompareAndDelete(ctx, "cad/any", nil); !errors.Is(err, ErrSealed) {
		t.Fatalf("CompareAndDelete(sealed) = %v, want ErrSealed", err)
	}
}

func TestStorageBarrier_LoadMigrationJournal_Faults(t *testing.T) {
	parallelUnderFIPS(t)
	errBackend := errors.New("journal read failed")
	var syntaxErr *json.SyntaxError

	tests := []struct {
		name    string
		prepare func(t *testing.T, b *StorageBarrier, fb *failingBackend)
		check   func(t *testing.T, j *MigrationJournal, err error)
	}{
		{
			name: "absent journal",
			check: func(t *testing.T, j *MigrationJournal, err error) {
				if err != nil || j != nil {
					t.Fatalf("LoadMigrationJournal = (%v, %v), want (nil, nil)", j, err)
				}
			},
		},
		{
			name: "empty journal",
			prepare: func(t *testing.T, b *StorageBarrier, fb *failingBackend) {
				if err := fb.inner.Put(context.Background(), b.migrationJournalPath(), []byte{}); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			check: func(t *testing.T, j *MigrationJournal, err error) {
				if err != nil || j != nil {
					t.Fatalf("LoadMigrationJournal = (%v, %v), want (nil, nil)", j, err)
				}
			},
		},
		{
			name: "corrupt journal",
			prepare: func(t *testing.T, b *StorageBarrier, fb *failingBackend) {
				if err := fb.inner.Put(context.Background(), b.migrationJournalPath(), []byte("{bad")); err != nil {
					t.Fatalf("Put: %v", err)
				}
			},
			check: func(t *testing.T, j *MigrationJournal, err error) {
				if !errors.As(err, &syntaxErr) || j != nil {
					t.Fatalf("LoadMigrationJournal = (%v, %v), want a *json.SyntaxError", j, err)
				}
			},
		},
		{
			name: "backend read error",
			prepare: func(_ *testing.T, _ *StorageBarrier, fb *failingBackend) {
				fb.getErr = errBackend
			},
			check: func(t *testing.T, j *MigrationJournal, err error) {
				if !errors.Is(err, errBackend) || j != nil {
					t.Fatalf("LoadMigrationJournal = (%v, %v), want %v", j, err, errBackend)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fb := newFailingBackend()
			b := newVerifyBarrier(t, fb, "journal-pass")
			if tc.prepare != nil {
				tc.prepare(t, b, fb)
			}
			j, err := b.LoadMigrationJournal(context.Background())
			tc.check(t, j, err)
		})
	}
}
