//go:debug fips140=only

package credentials

import (
	"bytes"
	"context"
	"crypto/fips140"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The go:debug line above runs this package's tests in FIPS 140-only mode,
// as the FIPS 140-3 CI shards do with GODEBUG=fips140=only: there a GCM
// built with cipher.NewGCM refuses a caller-chosen nonce, so a key wrap or
// a sealed value that used one fails on every credential operation.

// The software key wrap and the store's sealed values round-trip with
// FIPS 140-only enforced.
func TestKeyWrap_RoundTripsUnderFIPS140Only(t *testing.T) {
	require.True(t, fips140.Enforced(), "this test binary runs with fips140=only")
	ctx := context.Background()

	kek := bytes.Repeat([]byte{7}, dataKeySize)
	w, err := NewSoftwareKeyWrapper(kek)
	require.NoError(t, err)
	dataKey := bytes.Repeat([]byte{9}, dataKeySize)
	wrapped, err := w.WrapKey(ctx, dataKey)
	require.NoError(t, err)
	assert.NotContains(t, string(wrapped), string(dataKey), "the wrapped key does not hold the data key")
	got, err := w.UnwrapKey(ctx, wrapped)
	require.NoError(t, err)
	assert.Equal(t, dataKey, got)
	again, err := w.WrapKey(ctx, dataKey)
	require.NoError(t, err)
	assert.NotEqual(t, wrapped, again, "each wrap draws a fresh nonce")

	// The default strategy: a key-wrap key kept in the store.
	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("fips-secret")))
	raw, err := mem.Get(ctx, credentialPrefix+"db")
	require.NoError(t, err)
	assert.True(t, isSealed(raw), "the value is sealed at rest")
	assert.Equal(t, "fips-secret", retrieveString(t, svc, "db"))
}

// A data key wrapped before this change, by cipher.NewGCM under a
// caller-chosen nonce, still unwraps: the layout (12-byte nonce, ciphertext,
// 16-byte tag) is unchanged. The vector was sealed by that code.
func TestKeyWrap_OpensTheEarlierNonceLayout(t *testing.T) {
	kek := make([]byte, dataKeySize)
	for i := range kek {
		kek[i] = byte(i)
	}
	sealed, err := hex.DecodeString("6f6c642d6e6f6e63652d31328b7b8c2e9c6dce1d7388801ecd81af074bd142640b71d8d8b07c471d24b7d6dad26546da05ac8ddfff7ac70b286ba614")
	require.NoError(t, err)
	w, err := NewSoftwareKeyWrapper(kek)
	require.NoError(t, err)
	got, err := w.UnwrapKey(context.Background(), sealed)
	require.NoError(t, err)
	assert.Equal(t, "data key sealed by cipher.NewGCM", string(got))

	sealed[len(sealed)-1] ^= 1
	_, err = w.UnwrapKey(context.Background(), sealed)
	require.ErrorIs(t, err, ErrSealedValueCorrupt, "a changed tag does not open")
	_, err = w.UnwrapKey(context.Background(), sealed[:gcmNonceSize+gcmTagSize-1])
	require.ErrorIs(t, err, ErrSealedValueCorrupt, "a short value does not open")
}
