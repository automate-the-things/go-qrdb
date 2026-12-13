package credentials

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// sealedView reads st as the credential service does: credential values
// opened under the store's data key (default software strategy).
func sealedView(st Store) Store {
	if ss, ok := st.(*sealedStore); ok {
		return ss
	}
	return &sealedStore{inner: st}
}

// countingWrapper is a stand-in hardware strategy: it records its calls and
// wraps with a software key so the round trip is real.
type countingWrapper struct {
	inner  KeyWrapper
	wraps  int
	unwrap int
}

func (w *countingWrapper) Name() string { return "test-hsm" }

func (w *countingWrapper) WrapKey(ctx context.Context, key []byte) ([]byte, error) {
	w.wraps++
	return w.inner.WrapKey(ctx, key)
}

func (w *countingWrapper) UnwrapKey(ctx context.Context, wrapped []byte) ([]byte, error) {
	w.unwrap++
	return w.inner.UnwrapKey(ctx, wrapped)
}

func newCountingWrapper(t *testing.T) *countingWrapper {
	t.Helper()
	inner, err := NewSoftwareKeyWrapper(bytes.Repeat([]byte{7}, 32))
	require.NoError(t, err)
	return &countingWrapper{inner: inner}
}

// Under a store that keeps plaintext (seal.StrategyNone's memory backend),
// no credential value, retained version or staged value is plaintext at
// rest, and the data key is stored only wrapped.
func TestKeyWrap_ValuesAreNotPlaintextAtRest(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)

	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("first-secret")))
	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("second-secret"), GracePeriod: time.Hour})
	require.NoError(t, err)

	for _, key := range []string{credentialPrefix + "db", versionKey("db", 1)} {
		raw, err := mem.Get(ctx, key)
		require.NoError(t, err, key)
		assert.True(t, isSealed(raw), "%s is sealed", key)
		assert.False(t, bytes.Contains(raw, []byte("secret")), "%s holds no plaintext", key)
	}
	rec, err := mem.Get(ctx, keyringDataKey)
	require.NoError(t, err)
	assert.Contains(t, string(rec), strategyStoredKEK)

	got, err := svc.retrieveBytes(ctx, "db")
	require.NoError(t, err)
	assert.Equal(t, "second-secret", string(got))
	old, err := bufferString(svc.RetrieveCredentialVersionBuffer(ctx, "db", 1))
	require.NoError(t, err)
	assert.Equal(t, "first-secret", old)
}

// A configured strategy wraps the data key once and unwraps it once per
// service; a service with another strategy is refused, not handed garbage.
func TestKeyWrap_PluggableStrategy(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	w := newCountingWrapper(t)
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), WithKeyWrapper(w))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	require.NoError(t, svc.StoreCredential(ctx, "api", []byte("v2")))
	assert.Equal(t, 1, w.wraps, "one data key for the store")
	assert.LessOrEqual(t, w.unwrap, 1, "the data key is unwrapped at most once, then cached")

	other := newCountingWrapper(t)
	again, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), WithKeyWrapper(other))
	require.NoError(t, err)
	assert.Equal(t, "v1", retrieveString(t, again, "db"))
	assert.Equal(t, 1, other.unwrap, "a second service unwraps the stored key")
	assert.Equal(t, 0, other.wraps, "it creates no second data key")

	soft, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	_, err = soft.retrieveBytes(ctx, "db")
	require.ErrorIs(t, err, ErrKeyWrapStrategyMismatch)
}

// A software strategy with the wrong key-encryption key cannot open the
// data key.
func TestKeyWrap_WrongSoftwareKeyRefused(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	right, err := NewSoftwareKeyWrapper(bytes.Repeat([]byte{1}, 32))
	require.NoError(t, err)
	wrong, err := NewSoftwareKeyWrapper(bytes.Repeat([]byte{2}, 32))
	require.NoError(t, err)
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), WithKeyWrapper(right))
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))

	other, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), WithKeyWrapper(wrong))
	require.NoError(t, err)
	_, err = other.retrieveBytes(ctx, "db")
	require.Error(t, err)

	_, err = NewSoftwareKeyWrapper([]byte("short"))
	require.ErrorIs(t, err, ErrInvalidKeyWrapKey)
}

// A value written before sealing is read as it is, a guarded write against
// it holds, and the write reseals it.
func TestKeyWrap_UnsealedValueReadAndResealed(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	require.NoError(t, mem.Put(ctx, credentialPrefix+"db", []byte("old")))
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)

	assert.Equal(t, "old", retrieveString(t, svc, "db"))
	_, err = svc.RotateCredential(ctx, "db", RotateOptions{NewValue: []byte("new")})
	require.NoError(t, err)
	assert.Equal(t, "new", retrieveString(t, svc, "db"))
	raw, err := mem.Get(ctx, credentialPrefix+"db")
	require.NoError(t, err)
	assert.True(t, isSealed(raw))
}

// A sealed value opens only under the key it was written to, and a
// tampered one is refused.
func TestKeyWrap_SealedValueBoundToItsKey(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "a", []byte("va")))
	raw, err := mem.Get(ctx, credentialPrefix+"a")
	require.NoError(t, err)

	require.NoError(t, mem.Put(ctx, credentialPrefix+"b", raw))
	_, err = svc.retrieveBytes(ctx, "b")
	require.ErrorIs(t, err, ErrSealedValueCorrupt)

	tampered := bytes.Clone(raw)
	tampered[len(tampered)-1] ^= 1
	require.NoError(t, mem.Put(ctx, credentialPrefix+"a", tampered))
	_, err = svc.retrieveBytes(ctx, "a")
	require.ErrorIs(t, err, ErrSealedValueCorrupt)
}

// A sealed value in a store with no data key is reported, not returned.
func TestKeyWrap_SealedValueWithoutDataKey(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	require.NoError(t, mem.Put(ctx, credentialPrefix+"db", []byte(sealedMagic+"garbage")))
	_, err := sealedView(mem).Get(ctx, credentialPrefix+"db")
	require.ErrorIs(t, err, ErrDataKeyMissing)
}

// A wrapper failure surfaces as an error of the write.
func TestKeyWrap_WrapFailure(t *testing.T) {
	ctx := context.Background()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, seal.NewMemoryBackend(), testLogger(),
		WithKeyWrapper(failingWrapper{}))
	require.NoError(t, err)
	err = svc.StoreCredential(ctx, "db", []byte("v"))
	require.ErrorIs(t, err, errWrapFailed)
}

// readOnlyStore refuses every write and counts the attempts.
type readOnlyStore struct {
	Store
	writes int
}

var errReadOnly = errors.New("store is read-only")

func (r *readOnlyStore) Put(context.Context, string, []byte) error {
	r.writes++
	return errReadOnly
}

func (r *readOnlyStore) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	r.writes++
	return false, errReadOnly
}

func (r *readOnlyStore) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	r.writes++
	return false, errReadOnly
}

func (r *readOnlyStore) Delete(context.Context, string) error {
	r.writes++
	return errReadOnly
}

// A cold read of an existing sealed value loads the key-wrap key and the
// data key with Get alone: it reads under a store that refuses writes and
// attempts none.
func TestKeyWrap_ColdReadWritesNothing(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger())
	require.NoError(t, err)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("sealed-secret")))

	ro := &readOnlyStore{Store: mem}
	got, err := sealedView(ro).Get(ctx, credentialPrefix+"db")
	require.NoError(t, err)
	assert.Equal(t, "sealed-secret", string(got))
	assert.Zero(t, ro.writes, "a read attempts no write")

	empty := &readOnlyStore{Store: seal.NewMemoryBackend()}
	_, err = sealedView(empty).Get(ctx, credentialPrefix+"db")
	require.ErrorIs(t, err, seal.ErrSecretNotFound)
	assert.Zero(t, empty.writes, "a miss creates no key-wrap key")
}

var errWrapFailed = errors.New("hsm offline")

type failingWrapper struct{}

func (failingWrapper) Name() string { return "failing" }
func (failingWrapper) WrapKey(context.Context, []byte) ([]byte, error) {
	return nil, errWrapFailed
}
func (failingWrapper) UnwrapKey(context.Context, []byte) ([]byte, error) {
	return nil, errWrapFailed
}
