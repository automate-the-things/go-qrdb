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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

func newReservedService(t *testing.T, prefixes ...string) *CredentialService {
	t.Helper()
	svc, err := NewCredentialService(nil, nil, testLogger(), WithReservedPrefixes(prefixes...))
	require.NoError(t, err)
	return svc
}

func TestCheckNameReserved(t *testing.T) {
	svc := newReservedService(t, "app/", "host.")
	WithReservedPrefixes("later/")(svc)
	for name, reserved := range map[string]bool{
		"app/key":   true,
		"app/":      true,
		"host.tls":  true,
		"later/key": true,
		"app":       false,
		"App/key":   false,
		"my/app/k":  false,
		"":          false,
	} {
		err := svc.CheckNameReserved(name)
		if got := errors.Is(err, ErrReservedCredentialName); got != reserved {
			t.Errorf("CheckNameReserved(%q) = %v, want reserved = %v", name, err, reserved)
		}
		var typed *ReservedCredentialNameError
		if reserved && (!errors.As(err, &typed) || typed.Name != name || !strings.Contains(err.Error(), name)) {
			t.Errorf("CheckNameReserved(%q) = %v, want the name in the typed error", name, err)
		}
	}
	require.NoError(t, newReservedService(t).CheckNameReserved("app/key"), "no prefix reserves nothing")
}

// The service itself serves a reserved name: the hosting program's handle
// acts on it.
func TestReservedName_CoreServesIt(t *testing.T) {
	svc := newReservedService(t, "app/")
	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, "app/key", []byte("v")))
	got, err := svc.retrieveBytes(ctx, "app/key")
	require.NoError(t, err)
	require.Equal(t, "v", string(got))
}

// A failed scheduled rotation reports a reserved credential without its name,
// next to the other credential's own report.
func TestReservedName_FailedDueRotationWithheld(t *testing.T) {
	svc, _ := newFaultRotationService(t)
	WithReservedPrefixes("app/")(svc)
	svc.rotationSource = nil
	setFaultPolicy(t, svc, "app/key", 3)
	setFaultPolicy(t, svc, "db", 3)

	n, err := svc.RotateDue(t.Context(), rotationEpoch.Add(2*time.Hour))
	require.Zero(t, n)
	require.ErrorIs(t, err, ErrNoRotationValueSource)
	requireRotationErrorFor(t, err, "db")
	requireRotationErrorFor(t, err, withheldName)
	require.NotContains(t, err.Error(), "app/")
}

// A legacy record of a reserved credential that cannot be read fails the list
// and the migration conflicts of every caller: the error keeps the cause and
// withholds the record's key.
func TestReservedName_UnreadableLegacyRecordWithheld(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, credential, suffix string
		withheld                 bool
	}{
		{"reserved value", "app/key", "", true},
		{"reserved metadata", "app/key", metaSuffix, true},
		{"reserved version", "app/key", versionPrefix + "1", true},
		{"not reserved", "db", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy := seal.NewMemoryBackend()
			writeLegacy(t, legacy, tc.credential, "v2", "v1", nil)
			svc := newMigratingService(t, &unreadableStore{Store: legacy, key: legacyCredentialPrefix + tc.credential + tc.suffix},
				WithReservedPrefixes("app/"))
			require.NoError(t, svc.BindStore(ctx, seal.NewMemoryBackend()))

			_, listErr := svc.ListCredentials(ctx)
			_, conflictsErr := svc.ListMigrationConflicts(ctx)
			for _, err := range []error{listErr, conflictsErr} {
				require.ErrorIs(t, err, errInjected)
				require.Equal(t, !tc.withheld, strings.Contains(err.Error(), tc.credential), "error = %v", err)
			}
		})
	}
}

// unreadableStore fails every read of one key with an error that names it.
type unreadableStore struct {
	Store
	key string
}

func (u *unreadableStore) Get(ctx context.Context, key string) ([]byte, error) {
	if key == u.key {
		return nil, fmt.Errorf("get %q: %w", key, errInjected)
	}
	return u.Store.Get(ctx, key)
}

// A legacy migration that fails on a reserved credential refuses every verb,
// so its error reaches callers that asked for another name: it keeps the cause
// and withholds the credential's name.
func TestReservedName_FailedMigrationWithheld(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, credential string
		withheld         bool
	}{
		{"reserved", "app/key", true},
		{"not reserved", "db", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy, store := seal.NewMemoryBackend(), seal.NewMemoryBackend()
			writeLegacy(t, legacy, tc.credential, "v2", "v1", nil)
			require.NoError(t, store.Put(ctx, MigrationClaimPrefix+tc.credential, []byte("not json")))
			svc := newMigratingService(t, legacy, WithReservedPrefixes("app/"))
			require.NoError(t, svc.BindStore(ctx, store))

			_, err := svc.ListCredentials(ctx)
			require.ErrorIs(t, err, ErrCorruptMigrationClaim)
			require.Equal(t, !tc.withheld, strings.Contains(err.Error(), tc.credential), "error = %v", err)
		})
	}
}

func TestReservedWithholdLayoutConflict(t *testing.T) {
	svc := newReservedService(t, "app/")
	for _, tc := range []struct {
		name     string
		conflict *LayoutConflictError
		withheld bool
	}{
		{"a conflicting name is reserved", &LayoutConflictError{Names: []string{"db", "app/key"}}, true},
		{"a refused name is reserved", &LayoutConflictError{Refused: []string{"app/key"}}, true},
		{"no name is reserved", &LayoutConflictError{Names: []string{"db"}, Refused: []string{"api"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.withholdLayoutConflict(tc.conflict)
			var conflict *LayoutConflictError
			if !errors.As(err, &conflict) {
				t.Errorf("the conflict is no longer in the chain: %v", err)
			}
			if tc.withheld && strings.Contains(err.Error(), "app/") {
				t.Errorf("the error names a reserved credential: %v", err)
			}
			if !tc.withheld && err.Error() != tc.conflict.Error() {
				t.Errorf("error = %v, want it unchanged", err)
			}
		})
	}
	other := errors.New("other")
	require.Equal(t, other, svc.withholdLayoutConflict(other))
	require.NoError(t, svc.withholdLayoutConflict(nil))
	require.NoError(t, svc.withholdReserved(nil, "app/key"))
}
