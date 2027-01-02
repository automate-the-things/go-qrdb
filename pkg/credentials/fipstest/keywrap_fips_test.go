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

//go:debug fips140=only

// Package fipstest runs the credential key wrap with FIPS 140-only
// enforced. It is its own package because a go:debug line sets the mode
// for a whole test binary: in pkg/credentials it would run every test of
// that package under FIPS 140-only, which made its race run four times
// slower.
package fipstest

import (
	"bytes"
	"context"
	"crypto/fips140"
	"encoding/hex"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The storage layout these tests check: a credential value lives under
// the system prefix, and a sealed value starts with the sealed magic.
const (
	valueKeyPrefix = "__sys:credentials/"
	sealedMagic    = "QCK2"
	keySize        = 32
	// A 12-byte nonce and a 16-byte tag.
	sealOverhead = 12 + 16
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

	kek := bytes.Repeat([]byte{7}, keySize)
	w, err := credentials.NewSoftwareKeyWrapper(kek)
	require.NoError(t, err)
	dataKey := bytes.Repeat([]byte{9}, keySize)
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
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, mem, logger)
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("fips-secret")))
	raw, err := mem.Get(ctx, valueKeyPrefix+"db")
	require.NoError(t, err)
	assert.True(t, bytes.HasPrefix(raw, []byte(sealedMagic)), "the value is sealed at rest")
	assert.NotContains(t, string(raw), "fips-secret", "the value at rest is not the plaintext")
	buf, err := svc.RetrieveCredentialBuffer(ctx, "db")
	require.NoError(t, err)
	defer buf.Destroy()
	same, err := buf.EqualBytes([]byte("fips-secret"))
	require.NoError(t, err)
	assert.True(t, same, "the value opens under FIPS 140-only")
}

// A data key wrapped without an algorithm header is refused as such, whichever
// way its nonce was chosen: the vector was sealed by cipher.NewGCM under a
// caller-chosen nonce, in the layout (12-byte nonce, ciphertext, 16-byte tag)
// that opened before the header.
func TestKeyWrap_RefusesTheEarlierNonceLayout(t *testing.T) {
	ctx := context.Background()
	kek := make([]byte, keySize)
	for i := range kek {
		kek[i] = byte(i)
	}
	earlier, err := hex.DecodeString("6f6c642d6e6f6e63652d31328b7b8c2e9c6dce1d7388801ecd81af074bd142640b71d8d8b07c471d24b7d6dad26546da05ac8ddfff7ac70b286ba614")
	require.NoError(t, err)
	w, err := credentials.NewSoftwareKeyWrapper(kek)
	require.NoError(t, err)
	got, err := w.UnwrapKey(ctx, earlier)
	var missing *algparams.MissingHeaderError
	require.ErrorAs(t, err, &missing)
	require.ErrorIs(t, err, credentials.ErrSealedValueCorrupt)
	assert.Nil(t, got)

	// Put behind a header, the earlier layout does not open either: its
	// associated data name no algorithm.
	dataKey := bytes.Repeat([]byte{9}, keySize)
	wrapped, err := w.WrapKey(ctx, dataKey)
	require.NoError(t, err)
	header := wrapped[:len(wrapped)-sealOverhead-len(dataKey)]
	_, err = w.UnwrapKey(ctx, append(bytes.Clone(header), earlier...))
	require.ErrorIs(t, err, credentials.ErrSealedValueCorrupt)

	_, err = w.UnwrapKey(ctx, wrapped[:len(header)+sealOverhead-1])
	require.ErrorIs(t, err, credentials.ErrSealedValueCorrupt, "a short value does not open")
	wrapped[len(wrapped)-1] ^= 1
	_, err = w.UnwrapKey(ctx, wrapped)
	require.ErrorIs(t, err, credentials.ErrSealedValueCorrupt, "a changed tag does not open")
}
