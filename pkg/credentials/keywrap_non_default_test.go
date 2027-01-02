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
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestCredentialKeyring_NonDefaultRoundTripsAfterReopen: a data key created for
// an AEAD that is not the default, and wrapped with it by the default software
// strategy, keeps it. A service opened later over the same store, which would
// create a data key with the default, reads the values and seals new ones with
// the algorithm the record names. A service derived for a tenant selects what
// its parent does. In FIPS mode no such data key is created.
func TestCredentialKeyring_NonDefaultRoundTripsAfterReopen(t *testing.T) {
	ctx := context.Background()
	selected := withAlgorithms(algparams.Selection{AEAD: algparams.ChaCha20Poly1305})
	want := algparams.Header{AEAD: algparams.ChaCha20Poly1305}
	read := func(svc *CredentialService, name, value string) {
		t.Helper()
		buf, err := svc.RetrieveCredentialBuffer(ctx, name)
		require.NoError(t, err)
		defer buf.Destroy()
		same, err := buf.EqualBytes([]byte(value))
		require.NoError(t, err)
		assert.True(t, same, "the value of %s", name)
	}
	// headers checks the data key record, the wrapped key in it and the values.
	headers := func(st Store, names ...string) {
		t.Helper()
		raw, err := st.Get(ctx, keyringDataKey)
		require.NoError(t, err)
		var rec keyringRecord
		require.NoError(t, json.Unmarshal(raw, &rec))
		records := map[string][]byte{"data key record": rec.Header, "wrapped data key": rec.Wrapped}
		for _, name := range names {
			sealed, err := st.Get(ctx, credentialPrefix+name)
			require.NoError(t, err)
			require.True(t, isSealed(sealed), name)
			records[name] = sealed[len(sealedMagic):]
		}
		for name, record := range records {
			h, _, err := algparams.Parse(record)
			require.NoError(t, err, name)
			assert.Equal(t, want, h, name)
		}
	}

	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), selected)
	require.NoError(t, err)
	err = svc.StoreCredential(ctx, "db", []byte("first"))
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		require.ErrorAs(t, err, &unsupported)
		assert.True(t, unsupported.FIPS)
		for _, key := range []string{keyringDataKey, credentialPrefix + "db"} {
			stored, err := mem.Exists(ctx, key)
			require.NoError(t, err)
			assert.False(t, stored, "%s stored by a refused write", key)
		}
		return
	}
	require.NoError(t, err)

	reopened, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	read(reopened, "db", "first")
	require.NoError(t, reopened.StoreCredential(ctx, "api", []byte("second")))
	read(reopened, "api", "second")
	headers(mem, "db", "api")

	home := newHomeStore(t)
	derived, err := svc.ForTenant(ctx, "tenant-a", home, newLegacyBarrier(t))
	require.NoError(t, err)
	require.NoError(t, derived.StoreCredential(ctx, "db", []byte("third")))
	read(derived, "db", "third")
	headers(home, "db")
}
