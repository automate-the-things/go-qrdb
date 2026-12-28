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
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

const headerTestKey = credentialPrefix + "db"

func headerBytes(t *testing.T, h algparams.Header) []byte {
	t.Helper()
	b, err := h.MarshalBinary()
	require.NoError(t, err)
	return b
}

// sealedHeaderStore is a store holding "secret" sealed at headerTestKey, with
// its wrapper and its data key record.
func sealedHeaderStore(t *testing.T) (*seal.MemoryBackend, KeyWrapper, keyringRecord) {
	t.Helper()
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	w := newCountingWrapper(t)
	require.NoError(t, (&sealedStore{inner: mem, wrapper: w}).Put(ctx, headerTestKey, []byte("secret")))
	raw, err := mem.Get(ctx, keyringDataKey)
	require.NoError(t, err)
	var rec keyringRecord
	require.NoError(t, json.Unmarshal(raw, &rec))
	return mem, w, rec
}

// readWithRecord reads headerTestKey through a cold store whose data key
// record is rec.
func readWithRecord(t *testing.T, mem *seal.MemoryBackend, w KeyWrapper, rec keyringRecord) ([]byte, error) {
	t.Helper()
	ctx := context.Background()
	raw, err := json.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, mem.Put(ctx, keyringDataKey, raw))
	return (&sealedStore{inner: mem, wrapper: w}).Get(ctx, headerTestKey)
}

// The data key record names the AEAD the key is used with, and the name is
// bound into the wrap: a record without the header, or with any other, is
// refused with a typed error and no value is read or written under its key.
func TestCredentialKeyring_RecordCarriesHeader(t *testing.T) {
	aead := algparams.Header{AEAD: algparams.AES256GCM}

	t.Run("written and bound", func(t *testing.T) {
		mem, w, rec := sealedHeaderStore(t)
		h, rest, err := algparams.Parse(rec.Header)
		require.NoError(t, err)
		assert.Empty(t, rest)
		assert.Equal(t, aead, h)

		bound, err := w.UnwrapKey(context.Background(), rec.Wrapped)
		require.NoError(t, err)
		assert.True(t, bytes.HasPrefix(bound, rec.Header), "the header is wrapped with the key")
		assert.Len(t, bound, len(rec.Header)+dataKeySize)

		got, err := readWithRecord(t, mem, w, rec)
		require.NoError(t, err)
		assert.Equal(t, "secret", string(got))
	})

	t.Run("absent", func(t *testing.T) {
		mem, w, rec := sealedHeaderStore(t)
		rec.Header = nil
		_, err := readWithRecord(t, mem, w, rec)
		opErr(t, err, "decode data key")
		var missing *algparams.MissingHeaderError
		require.ErrorAs(t, err, &missing)

		before, err := mem.Get(context.Background(), headerTestKey)
		require.NoError(t, err)
		err = (&sealedStore{inner: mem, wrapper: w}).Put(context.Background(), headerTestKey, []byte("next"))
		require.ErrorAs(t, err, &missing)
		after, err := mem.Get(context.Background(), headerTestKey)
		require.NoError(t, err)
		assert.Equal(t, before, after, "a refused record stops the write")
	})

	t.Run("malformed", func(t *testing.T) {
		withKDF := algparams.Header{AEAD: algparams.AES256GCM, KDF: algparams.HKDFSHA256, KDFOutputLength: dataKeySize}
		for name, header := range map[string][]byte{
			"bytes after it": append(headerBytes(t, aead), 0),
			"cut short":      headerBytes(t, aead)[:5],
			"names a KDF":    headerBytes(t, withKDF),
			"names no AEAD":  headerBytes(t, algparams.Header{MAC: algparams.HMACSHA256}),
		} {
			t.Run(name, func(t *testing.T) {
				mem, w, rec := sealedHeaderStore(t)
				rec.Header = header
				_, err := readWithRecord(t, mem, w, rec)
				opErr(t, err, "decode data key")
				var malformed *algparams.MalformedHeaderError
				require.ErrorAs(t, err, &malformed)
			})
		}
	})

	t.Run("unknown algorithm", func(t *testing.T) {
		mem, w, rec := sealedHeaderStore(t)
		rec.Header = bytes.Replace(rec.Header, []byte("GCM"), []byte("XYZ"), 1)
		_, err := readWithRecord(t, mem, w, rec)
		var unsupported *algparams.UnsupportedAlgorithmError
		require.ErrorAs(t, err, &unsupported)
		assert.Equal(t, "AES-256-XYZ", unsupported.Name)
	})

	t.Run("not the wrapped one", func(t *testing.T) {
		mem, w, rec := sealedHeaderStore(t)
		wrapped, err := w.WrapKey(context.Background(), bytes.Repeat([]byte{1}, dataKeySize))
		require.NoError(t, err)
		rec.Wrapped = wrapped
		_, err = readWithRecord(t, mem, w, rec)
		opErr(t, err, "unwrap data key")
		var malformed *algparams.MalformedHeaderError
		require.ErrorAs(t, err, &malformed)
	})

	t.Run("key of another size", func(t *testing.T) {
		mem, w, rec := sealedHeaderStore(t)
		wrapped, err := w.WrapKey(context.Background(), append(bytes.Clone(rec.Header), "short"...))
		require.NoError(t, err)
		rec.Wrapped = wrapped
		_, err = readWithRecord(t, mem, w, rec)
		opErr(t, err, "unwrap data key")
	})
}

// A value in the form that named no algorithm is refused with a typed error on
// every path that opens one, and never handed out as the credential.
func TestCredentialSealedValue_RefusesQCK1(t *testing.T) {
	ctx := context.Background()
	mem, w, _ := sealedHeaderStore(t)
	raw, err := mem.Get(ctx, headerTestKey)
	require.NoError(t, err)
	body, ok := bytes.CutPrefix(raw, append([]byte("QCK2"), headerBytes(t, defaultAlgorithms)...))
	require.True(t, ok, "a sealed value is the magic, the header and the ciphertext")
	require.NoError(t, mem.Put(ctx, headerTestKey, append([]byte("QCK1"), body...)))

	ss := &sealedStore{inner: mem, wrapper: w}
	refused := func(err error) {
		t.Helper()
		var missing *algparams.MissingHeaderError
		require.ErrorAs(t, err, &missing)
		require.ErrorIs(t, err, ErrSealedValueCorrupt)
	}
	got, err := ss.Get(ctx, headerTestKey)
	refused(err)
	assert.Nil(t, got)
	swapped, err := ss.CompareAndSwap(ctx, headerTestKey, []byte("secret"), []byte("next"))
	refused(err)
	assert.False(t, swapped)
}

// Plaintext stored before the store sealed anything may begin with the refused
// form's magic; it is still read as the plaintext it is.
func TestCredentialSealedValue_PlaintextBeginningQCK1ReadVerbatim(t *testing.T) {
	ctx := context.Background()
	const plain = "QCK1-looking plaintext"
	mem := seal.NewMemoryBackend()
	require.NoError(t, mem.Put(ctx, headerTestKey, []byte(plain)))
	ss := &sealedStore{inner: mem}
	got, err := ss.Get(ctx, headerTestKey)
	require.NoError(t, err)
	assert.Equal(t, plain, string(got), "a store without a data key holds only plaintext")

	require.NoError(t, ss.Put(ctx, credentialPrefix+"other", []byte("sealed")))
	got, err = (&sealedStore{inner: mem}).Get(ctx, headerTestKey)
	require.NoError(t, err)
	assert.Equal(t, plain, string(got), "the format record names it")
}

// A sealed value's header selects the algorithm and is authenticated: a value
// whose header was changed is refused, never returned.
func TestCredentialSealedValue_HeaderChecked(t *testing.T) {
	ctx := context.Background()
	mem, w, _ := sealedHeaderStore(t)
	raw, err := mem.Get(ctx, headerTestKey)
	require.NoError(t, err)
	header := headerBytes(t, defaultAlgorithms)
	body := raw[len(sealedMagic)+len(header):]
	read := func(header []byte) error {
		t.Helper()
		require.NoError(t, mem.Put(ctx, headerTestKey, bytes.Join([][]byte{[]byte(sealedMagic), header, body}, nil)))
		got, err := (&sealedStore{inner: mem, wrapper: w}).Get(ctx, headerTestKey)
		require.Error(t, err)
		assert.Nil(t, got)
		return err
	}

	err = read(bytes.Replace(header, []byte("GCM"), []byte("XYZ"), 1))
	var unsupported *algparams.UnsupportedAlgorithmError
	require.ErrorAs(t, err, &unsupported)
	assert.NotErrorIs(t, err, ErrSealedValueCorrupt, "an algorithm this build lacks is not a damaged value")

	err = read(headerBytes(t, algparams.Header{AEAD: algparams.AES256GCM, MAC: algparams.HMACSHA256}))
	var malformed *algparams.MalformedHeaderError
	require.ErrorAs(t, err, &malformed)
	require.ErrorIs(t, err, ErrSealedValueCorrupt)

	var missing *algparams.MissingHeaderError
	require.ErrorAs(t, read(nil), &missing)

	// The associated data hold the header: the same key, nonce and name
	// without it in them do not open the value.
	aead, err := defaultAlgorithms.NewAEAD(bytes.Repeat([]byte{4}, dataKeySize))
	require.NoError(t, err)
	sealed := append(bytes.Clone(header), aead.Seal(nil, nil, []byte("v"), []byte(sealedAADPrefix+headerTestKey))...)
	_, err = openWithHeader(bytes.Repeat([]byte{4}, dataKeySize), sealed, sealedAADPrefix, headerTestKey)
	require.ErrorIs(t, err, ErrSealedValueCorrupt)
}

// A header this build cannot use seals nothing, and a key of the wrong size
// is an error of the seal and the open.
func TestSealWithHeader_Refusals(t *testing.T) {
	key := bytes.Repeat([]byte{4}, dataKeySize)
	_, err := sealWithHeader(algparams.Header{}, key, []byte("v"), wrapAADPrefix, "")
	require.Error(t, err)
	_, err = sealWithHeader(defaultAlgorithms, key[:5], []byte("v"), wrapAADPrefix, "")
	require.Error(t, err)
	sealed, err := sealWithHeader(defaultAlgorithms, key, []byte("v"), wrapAADPrefix, "")
	require.NoError(t, err)
	_, err = openWithHeader(key[:5], sealed, wrapAADPrefix, "")
	require.Error(t, err)

	_, err = newKeyringRecord(context.Background(), newCountingWrapper(t), algparams.Header{AEAD: "none"}, key)
	opErr(t, err, "encode data key")
}

// A fault of the store's format record, or a record that does not decode,
// surfaces as an error of the write or the read that needed it: a value that
// does not open is not taken for plaintext on a guess.
func TestSealedStore_FormatRecordFaults(t *testing.T) {
	ctx := context.Background()
	f := newKeyringFaultStore()
	f.failGet[keyringFormatKey] = true
	opErr(t, (&sealedStore{inner: f}).Put(ctx, headerTestKey, []byte("v")), "read value format")

	f = newKeyringFaultStore()
	f.failPIA[keyringFormatKey] = true
	opErr(t, (&sealedStore{inner: f}).Put(ctx, headerTestKey, []byte("v")), "write value format")

	f = newKeyringFaultStore()
	require.NoError(t, f.Store.Put(ctx, headerTestKey, []byte("plain")))
	f.failGet[headerTestKey] = true
	opErr(t, (&sealedStore{inner: f}).Put(ctx, credentialPrefix+"other", []byte("v")), "scan value format")

	f = newKeyringFaultStore()
	require.NoError(t, (&sealedStore{inner: f}).Put(ctx, headerTestKey, []byte("v")))
	require.NoError(t, f.Store.Put(ctx, headerTestKey, []byte(headerlessMagic+"x")))
	f.failGet[keyringFormatKey] = true
	_, err := (&sealedStore{inner: f}).Get(ctx, headerTestKey)
	opErr(t, err, "read value format")

	f.failGet[keyringFormatKey] = false
	require.NoError(t, f.Store.Put(ctx, keyringFormatKey, []byte("{")))
	_, err = (&sealedStore{inner: f}).Get(ctx, headerTestKey)
	opErr(t, err, "decode value format")

	require.NoError(t, f.Store.Delete(ctx, keyringFormatKey))
	_, err = (&sealedStore{inner: f}).Get(ctx, headerTestKey)
	require.ErrorIs(t, err, ErrSealedValueCorrupt, "a store without a format record names no plaintext")
}
