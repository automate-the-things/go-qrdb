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

// Package dek implements the per-tenant data encryption keyring: a versioned
// set of AEAD keys that encrypt application data on a tenant's behalf
// without the key ever leaving the server.
//
// # Where the keyring lives
//
// The keyring is one record in the tenant's own store, as resolved by
// tenant.StoreResolver — the same store that holds the tenant's identity
// records. That choice gives it every property the tenant's identity already
// has, with no second mechanism:
//
//   - a dedicated-isolation tenant's record is encrypted under the tenant's
//     own barrier and replicated through the system shard;
//   - a prefix tenant's record sits in the replicated shared store, protected
//     at rest by the system barrier;
//   - a sealed tenant's keyring is unreachable, because the resolver refuses a
//     sealed tenant;
//   - a deleted tenant's keyring is unreachable from the teardown fence on,
//     and is destroyed with the tenant's barrier or reclaimed keyspace.
//
// A barrier configured with protection "none" stores data in plaintext, and
// so does it store this record: the keyring follows the barrier's at-rest
// protection, exactly as identity records do. Operators that need at-rest
// protection select a keyed barrier strategy.
//
// # Every version's key is wrapped under a KEK
//
// Each version's own key is itself a data-encrypting key (DEK),
// wrapped under a key-encrypting key (KEK) through pkg/keywrap's Provider
// seam -- the same seam the backup feature uses, shaped like pkg/cakey.Provider.
// NewKeyring resolves "software" (keywrap.SoftwareProvider, confined to a
// configured key directory) by default; WithKeyWrapRegistry/
// WithKeyWrapProvider install a go-xkms-registered hardware or cloud-KMS
// provider instead, the identical composition shape backup's own
// WithKeyWrapRegistry/WithKeyWrapProvider use. Each tenant's KEK key
// reference (keyRef) is tenant-scoped and configurable (WithKeyRef); it
// defaults to the tenant ID itself. The record never stores a version's
// plaintext key -- only its wrapped bytes, the provider ID that wrapped it
// and the key reference it was wrapped under, so the stored record alone is
// useless without that provider and reference. See
// docs/key-wrapping/architecture.md and docs/tenant-dek/architecture.md.
//
// # Every version names its algorithm
//
// A version's record carries an algorithm header (pkg/crypto/algparams), the
// default AES-256-GCM included, and so does every ciphertext. The cipher is
// built from the header that was read; none is assumed. A key-wrap provider
// takes no associated data, so the header also rides in front of the key
// inside what the provider wraps, and the two copies are compared when the
// key is unwrapped. A ciphertext binds its header into the AEAD.
//
// # Application keys are not barrier epochs
//
// The keyring's keys are independent random keys, not the barrier's storage
// epochs. Rotating or retiring a keyring version never touches the tenant's
// stored data, and rotating the barrier never invalidates a keyring
// ciphertext.
//
// # Versions
//
// Rotate adds a version and makes it current; earlier versions keep
// decrypting. Rewrap moves a ciphertext to the current version without
// returning its plaintext. Retire destroys an old version's key; the current
// version cannot be retired. Retirement is irreversible, and the keyring
// cannot know where ciphertexts are stored, so a caller rewraps everything
// still under a version before retiring it.
//
// # Old-format records are refused, not migrated
//
// A record of a lower format number stored its keys in plaintext (format 1)
// or named no algorithm for them (format 2). Such a record is refused with
// *LegacyKeyringFormatError on first read -- never silently read as if it
// were current, and never migrated in place. A ciphertext of a format without
// an algorithm header is refused with *MalformedCiphertextError.
package dek

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	// Algorithm is the AEAD a new keyring version uses by default. An existing
	// version uses the one its record names.
	Algorithm = algparams.AES256GCM

	// KeySize is the size of every keyring key in bytes.
	KeySize = 32

	// keyringStoreKey is the record's key inside the tenant's resolved store.
	// The "__sys:" segment keeps it disjoint from the entity keys the
	// identity stores write into the same namespace.
	keyringStoreKey = "__sys:dek/keyring"

	// recordFormat is the stored record's schema version. Format 3 wraps
	// every version's key under a KEK (pkg/keywrap.Provider) and names its
	// algorithm in a header, stored beside the wrapped key and inside it.
	recordFormat = 3

	// legacyRecordFormat is the oldest earlier record shape: a plaintext key
	// per version. Format 2 wrapped the key and named no algorithm. read
	// refuses every format from this one up to recordFormat with
	// *LegacyKeyringFormatError rather than treating it as corrupt (its
	// shape is well-formed for what it is) or migrating it silently.
	legacyRecordFormat = 1

	// maxUpdateAttempts bounds the compare-and-swap retry loop. Every round
	// has at least one winner, so this only fails under sustained contention
	// far beyond key-management traffic.
	maxUpdateAttempts = 16
)

// Ciphertext layout:
//
//	offset  size  field
//	0       4     magic "QDEK"
//	4       1     format (3: default keyring, 4: named key)
//	5       8     key version, big-endian
//	13      n     algorithm header (pkg/crypto/algparams), which ends itself
//	13+n    ...   output of the AEAD it names: nonce(12) || ciphertext || tag(16)
//
// Everything before the AEAD output, the tenant ID and the caller's associated
// data are all bound into the additional data, so neither the version, the
// algorithm nor the tenant can be changed without failing authentication. A
// named key's ciphertext (format 4, named.go) also binds the key name, after
// the tenant ID. Formats 1 and 2 are the same without an algorithm header, and
// are refused.
const (
	ciphertextMagic     = "QDEK"
	ciphertextFormat    = 3
	headerVersionOffset = 5
	headerLen           = 13
	gcmOverhead         = 12 + 16
)

// StoreResolver maps a tenant to the store that holds its keyring.
// tenant.StoreResolver satisfies it.
type StoreResolver interface {
	Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error)
}

// Sealed is the result of Encrypt.
type Sealed struct {
	// Ciphertext is opaque to callers; it carries the key version internally.
	Ciphertext []byte
	// Version is the key version the ciphertext was sealed under.
	Version uint64
}

// Opened is the result of Decrypt.
type Opened struct {
	Plaintext []byte
	Version   uint64
}

// Rewrapped is the result of Rewrap.
type Rewrapped struct {
	Ciphertext  []byte
	FromVersion uint64
	ToVersion   uint64
}

// Status describes a tenant's keyring. It never carries key material.
type Status struct {
	TenantID string
	// Algorithm is the AEAD the current version's record names; without a
	// keyring, the one its first version will use.
	Algorithm string
	// Current is the version new encryptions use; 0 means the tenant has no
	// keyring yet (the first Encrypt or Rotate creates version 1).
	Current  uint64
	Versions []VersionInfo
	// KeyName is the named key's name; empty for the default keyring.
	KeyName string
	// DisabledAt is set once the named key has been disabled.
	DisabledAt *time.Time
	// DestroyedAt is set once the named key's material has been destroyed.
	DestroyedAt *time.Time
}

// VersionInfo describes one keyring version. It never carries key material;
// ProviderID and KeyRef name the KEK that wrapped the version's key, for
// audit -- never the key itself. Both are empty for a retired version, whose
// wrapped key has been destroyed.
type VersionInfo struct {
	Version   uint64
	CreatedAt time.Time
	// RetiredAt is set once the version's key has been destroyed.
	RetiredAt *time.Time
	// ProviderID is the keywrap.Provider ID that wrapped this version's key.
	ProviderID string
	// KeyRef is the key reference (tenant-scoped) the provider wrapped it
	// under.
	KeyRef string
}

// keyringRecord is the stored form of a keyring: the tenant's default
// keyring, or one named key (named.go). Name, DisabledAt and DestroyedAt are
// set only on a named key's record, and are omitted when empty, so the
// default keyring's stored bytes are those of a record without them.
type keyringRecord struct {
	Format   int             `json:"format"`
	Current  uint64          `json:"current"`
	Versions []versionRecord `json:"versions"`
	// Name is the named key's name; empty for the default keyring.
	Name string `json:"name,omitempty"`
	// DisabledAt is when the named key was disabled.
	DisabledAt *time.Time `json:"disabled_at,omitempty"`
	// DestroyedAt is when the named key's material was destroyed. The
	// record then stays as a tombstone that keeps the name taken.
	DestroyedAt *time.Time `json:"destroyed_at,omitempty"`
	// Revision is raised by every RewrapKey, so the bytes it writes differ
	// from the bytes it read even when the provider returns the wrapping
	// already stored: otherwise two concurrent replacements could both win.
	// It is absent until the first one, and a reader that does not know it
	// ignores it.
	Revision uint64 `json:"revision,omitempty"`
}

// versionRecord is one stored version. WrappedKey, ProviderID and KeyRef are
// all cleared once retired -- the wrapped bytes alone are useless without
// the provider and reference that wrapped them, but retiring destroys all
// three so none of it lingers in the record. Header stays: it is the algorithm
// header of the version's key, which names the AEAD and is no key material.
type versionRecord struct {
	Version    uint64     `json:"version"`
	Header     []byte     `json:"header,omitempty"`
	WrappedKey []byte     `json:"wrapped_key,omitempty"`
	ProviderID string     `json:"provider_id,omitempty"`
	KeyRef     string     `json:"key_ref,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	RetiredAt  *time.Time `json:"retired_at,omitempty"`
}

// Keyring serves every tenant's versioned DEK keyring.
//
// It holds no key material between calls: each operation reads the tenant's
// record, unwraps the version's key through the configured keywrap.Provider,
// applies it and wipes it. That keeps every node of a cluster consistent
// with the replicated record — a rotation or retirement on one node is in
// force on all of them at the next call — at the cost of one store read and
// one KEK wrap/unwrap per operation, which key-management traffic easily
// affords.
type Keyring struct {
	resolver StoreResolver
	random   io.Reader
	now      func() time.Time

	// keyWrap resolves the keywrap.Provider a version's ProviderID names.
	// Defaults to a registry holding only "software" (lazily constructed,
	// confined to keyDir) when no WithKeyWrapRegistry/WithKeyWrapProvider
	// option is applied.
	keyWrap keywrap.Registry

	// keyWrapExtra is a single additional provider WithKeyWrapProvider
	// supplies, registered into keyWrap at construction time under its
	// own ProviderID.
	keyWrapExtra keywrap.Provider

	// keyDir is the directory the built-in "software" key-wrap provider's
	// key files must live inside (keywrap.NewSoftwareProvider). Consulted
	// lazily, the first time "software" is resolved through the default
	// registry -- never used when a caller supplies its own registry or
	// provider.
	keyDir string

	// providerID is the keywrap.Provider ID every NEW version wraps its
	// key under. Defaults to keywrap.SoftwareProviderID.
	providerID string

	// keyRefFunc computes the tenant-scoped key reference a new version's
	// key is wrapped under. Defaults to the tenant ID itself.
	keyRefFunc func(tenantID string) string

	// algorithms names the AEAD of every NEW version. An existing version
	// keeps the one its header names.
	algorithms algparams.Selection

	// softwareProviderMu guards the lazily-constructed, cached "software"
	// provider instance (and the *os.Root NewSoftwareProvider opens),
	// mirroring service.BackupService's identical cache and the identical
	// reason: constructing it fresh on every call would leak one open
	// directory file descriptor per call.
	softwareProviderMu  sync.Mutex
	softwareProvider    *keywrap.SoftwareProvider
	softwareProviderErr error
}

// KeyringOption configures optional Keyring behavior.
type KeyringOption func(*Keyring)

// WithKeyWrapRegistry configures the keywrap.Registry used to resolve a
// version's KEK provider, replacing the default (software-only) registry.
// go-xkms and other embedders use this to install a registry carrying
// hardware or cloud-KMS providers -- the same With* composition shape
// service.WithKeyWrapRegistry uses for backup.
func WithKeyWrapRegistry(r keywrap.Registry) KeyringOption {
	return func(k *Keyring) { k.keyWrap = r }
}

// WithKeyWrapProvider registers a single additional keywrap.Provider under
// its own ProviderID into the (default, software-only, unless
// WithKeyWrapRegistry was also applied) registry. The narrower sibling of
// WithKeyWrapRegistry for an embedder with exactly one extra provider and no
// registry of its own to supply.
func WithKeyWrapProvider(p keywrap.Provider) KeyringOption {
	return func(k *Keyring) { k.keyWrapExtra = p }
}

// WithKeyDir configures the directory the built-in "software" key-wrap
// provider's key files must live inside (see the field's own doc comment).
// Only consulted when no WithKeyWrapRegistry/WithKeyWrapProvider option
// supplies a registry of the caller's own.
func WithKeyDir(dir string) KeyringOption {
	return func(k *Keyring) { k.keyDir = dir }
}

// WithProviderID sets the keywrap.Provider ID every NEW version wraps its
// key under. Defaults to keywrap.SoftwareProviderID. Existing versions keep
// the provider ID they were wrapped under regardless of this setting --
// only Rotate (and Rewrap, for a non-current version) mints a version under
// the CURRENT setting.
func WithProviderID(id string) KeyringOption {
	return func(k *Keyring) { k.providerID = id }
}

// WithKeyRef configures the tenant-scoped key reference function a new
// version's key is wrapped under. Defaults to the tenant ID itself, which
// gives every tenant a distinct KEK reference under the configured
// provider with no further composition required. fn must return a
// reference the configured provider can resolve -- for the built-in
// "software" provider, a bare file name with no path separator (see
// keywrap.SoftwareProvider's own doc comment).
func WithKeyRef(fn func(tenantID string) string) KeyringOption {
	return func(k *Keyring) { k.keyRefFunc = fn }
}

// NewKeyring returns a Keyring over resolver. Returns an error when
// WithKeyWrapProvider names a provider ID already present in the registry
// it is being installed into (the caller's own WithKeyWrapRegistry, or the
// default) -- the identical collision check service.NewBackupService makes
// for the same option.
func NewKeyring(resolver StoreResolver, opts ...KeyringOption) (*Keyring, error) {
	if resolver == nil {
		return nil, &InvalidInputError{Op: "NewKeyring", Field: "store resolver"}
	}
	k := &Keyring{
		resolver: resolver,
		random:   rand.Reader,
		now:      func() time.Time { return time.Now().UTC() },
	}
	for _, opt := range opts {
		opt(k)
	}
	if k.keyWrap == nil {
		k.keyWrap = keywrap.NewRegistry()
		_ = k.keyWrap.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
			return k.resolveSoftwareProvider()
		})
	}
	if k.keyWrapExtra != nil {
		if err := k.keyWrap.Register(k.keyWrapExtra.ProviderID(), func() (keywrap.Provider, error) {
			return k.keyWrapExtra, nil
		}); err != nil {
			return nil, err
		}
	}
	if k.providerID == "" {
		k.providerID = keywrap.SoftwareProviderID
	}
	if k.keyRefFunc == nil {
		k.keyRefFunc = func(tenantID string) string { return tenantID }
	}
	return k, nil
}

// Close releases the built-in "software" provider's cached *os.Root, if the
// default registry ever resolved one. Safe to call even when it never was;
// a no-op in that case. Mirrors service.BackupService.Close for the
// identical reason.
func (k *Keyring) Close() error {
	k.softwareProviderMu.Lock()
	defer k.softwareProviderMu.Unlock()
	if k.softwareProvider == nil {
		return nil
	}
	return k.softwareProvider.Close()
}

// DestroyErasesHistory reports that a DestroyKey that succeeds has removed
// every earlier revision of the key's record. A type that embeds the keyring
// inherits the statement; a provider that keeps its keys elsewhere has no such
// method.
func (k *Keyring) DestroyErasesHistory() bool { return true }

// resolveSoftwareProvider lazily constructs and caches the built-in
// "software" provider, confined to keyDir. Returns *KeyDirNotConfiguredError
// when keyDir was never configured -- there is no implicit directory to
// fall back to (service.BackupService.resolveSoftwareProvider holds the
// identical refusal for the identical reason).
func (k *Keyring) resolveSoftwareProvider() (keywrap.Provider, error) {
	k.softwareProviderMu.Lock()
	defer k.softwareProviderMu.Unlock()
	if k.softwareProvider != nil || k.softwareProviderErr != nil {
		return k.softwareProvider, k.softwareProviderErr
	}
	if k.keyDir == "" {
		k.softwareProviderErr = &KeyDirNotConfiguredError{}
		return nil, k.softwareProviderErr
	}
	provider, err := keywrap.NewSoftwareProvider(k.keyDir)
	if err != nil {
		k.softwareProviderErr = err
		return nil, err
	}
	k.softwareProvider = provider
	return provider, nil
}

// wrapKeyWrapLookupError renders a keywrap.Lookup (or Provider call)
// failure for a caller: *KeyDirNotConfiguredError -- a SERVER-side
// capability gap, never a caller-supplied value the request could fix -- is
// returned AS ITSELF, and so is the *feature.NotActiveError of a wrap the
// cluster does not allow yet, which a retry gets past; every other failure
// (an unregistered provider ID, the software provider's own KeyAccessError,
// or an Unwrap authentication failure) collapses into *KeyWrapFailedError,
// deliberately not distinguished further -- the same discipline
// AuthenticationFailedError holds one layer up, and
// service.wrapKeyWrapLookupError holds for backup.
func wrapKeyWrapLookupError(err error, tenantID string, version uint64) error {
	var noDir *KeyDirNotConfiguredError
	if errors.As(err, &noDir) {
		return noDir
	}
	var inactive *feature.NotActiveError
	if errors.As(err, &inactive) {
		return inactive
	}
	return &KeyWrapFailedError{TenantID: tenantID, Version: version, Err: err}
}

// wrapKey generates a fresh random DEK and wraps header followed by it under
// the configured provider and the tenant-scoped key reference WithKeyRef
// computes, returning the version record fields to store. The plaintext key
// exists only for the duration of this call and is wiped before returning.
func (k *Keyring) wrapKey(ctx context.Context, tenantID string, header []byte) (wrapped []byte, providerID, keyRef string, err error) {
	// The new key is generated into protected memory and handed to the
	// provider from there, so it never exists on the Go heap.
	key, err := secure.NewBuffer(len(header) + KeySize)
	if err != nil {
		return nil, "", "", &CryptoError{Op: "protect key", Err: err}
	}
	defer key.Destroy()
	if err := key.WithBytes(func(b []byte) error {
		_, err := io.ReadFull(k.random, b[copy(b, header):])
		return err
	}); err != nil {
		return nil, "", "", &CryptoError{Op: "generate key", Err: err}
	}

	providerID = k.providerID
	keyRef = k.keyRefFunc(tenantID)

	provider, err := keywrap.Lookup(k.keyWrap, providerID)
	if err != nil {
		return nil, "", "", wrapKeyWrapLookupError(err, tenantID, 0)
	}
	// The borrow on key is held across Wrap so the provider reads the key in
	// place. The provider has no handle to key, so it cannot reenter key's own
	// lock, and go-enclave locks each enclave independently, so any protected
	// memory the provider allocates for itself cannot contend with this borrow.
	var wrapErr error
	if err := key.WithBytes(func(b []byte) error {
		wrapped, wrapErr = provider.Wrap(ctx, keyRef, b)
		return nil
	}); err != nil {
		return nil, "", "", &CryptoError{Op: "read key", Err: err}
	}
	if err := wrapErr; err != nil {
		return nil, "", "", wrapKeyWrapLookupError(err, tenantID, 0)
	}
	return wrapped, providerID, keyRef, nil
}

// unwrapKey returns v's key (see unwrapVersion). The caller wipes it once
// done.
func (k *Keyring) unwrapKey(ctx context.Context, tenantID string, v *versionRecord) ([]byte, error) {
	plain, err := k.unwrapVersion(ctx, tenantID, v)
	if err != nil {
		return nil, err
	}
	return plain[len(v.Header):], nil
}

// unwrapVersion resolves v's provider and unwraps what wrapKey wrapped: v's
// algorithm header followed by its key. It refuses a result whose header is
// not the one v's record carries, so a record edited to name another algorithm
// yields no key, and one that does not then hold exactly KeySize bytes -- a
// buggy or malicious registered provider returning anything else would
// otherwise construct a silently weaker cipher, the same guard
// service.BackupService.resolveDEK holds over provider.Unwrap. The caller
// wipes the result once done.
func (k *Keyring) unwrapVersion(ctx context.Context, tenantID string, v *versionRecord) ([]byte, error) {
	provider, err := keywrap.Lookup(k.keyWrap, v.ProviderID)
	if err != nil {
		return nil, wrapKeyWrapLookupError(err, tenantID, v.Version)
	}
	plain, err := provider.Unwrap(ctx, v.KeyRef, v.WrappedKey)
	if err != nil {
		return nil, &KeyWrapFailedError{TenantID: tenantID, Version: v.Version, Err: err}
	}
	if len(plain) != len(v.Header)+KeySize {
		secure.Wipe(plain)
		return nil, &KeyWrapFailedError{TenantID: tenantID, Version: v.Version, Err: &keywrap.UnwrapFailedError{}}
	}
	if !bytes.HasPrefix(plain, v.Header) {
		secure.Wipe(plain)
		return nil, &KeyWrapFailedError{TenantID: tenantID, Version: v.Version, Err: &recordShapeError{reason: "wrapped key and record name different algorithms"}}
	}
	return plain, nil
}

// Encrypt seals plaintext under the tenant's current key version, creating
// the keyring at version 1 on first use. aad is bound into the ciphertext and
// must be presented unchanged to Decrypt and Rewrap.
func (k *Keyring) Encrypt(ctx context.Context, tenantID string, plaintext, aad []byte) (*Sealed, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Encrypt", Field: "tenant ID"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, _, err := k.read(ctx, tenantID, store)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		rec, err = k.update(ctx, tenantID, store, func(rec *keyringRecord) (bool, error) {
			return k.ensureVersion(ctx, tenantID, rec)
		})
		if err != nil {
			return nil, err
		}
	}
	cur := rec.find(rec.Current)
	key, err := k.unwrapKey(ctx, tenantID, cur)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(key)
	ct, err := seal(tenantID, cur, key, plaintext, aad)
	if err != nil {
		return nil, err
	}
	return &Sealed{Ciphertext: ct, Version: rec.Current}, nil
}

// Decrypt opens a ciphertext produced by Encrypt or Rewrap for the same
// tenant and aad.
func (k *Keyring) Decrypt(ctx context.Context, tenantID string, ciphertext, aad []byte) (*Opened, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Decrypt", Field: "tenant ID"}
	}
	ct, err := parseCiphertext(ciphertext, "")
	if err != nil {
		return nil, err
	}
	rec, err := k.loadForUse(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	plaintext, err := k.open(ctx, tenantID, rec, ct, aad)
	if err != nil {
		return nil, err
	}
	return &Opened{Plaintext: plaintext, Version: ct.version}, nil
}

// Rewrap re-seals a ciphertext under the tenant's current key version. The
// plaintext never leaves this call. A ciphertext already under the current
// version is authenticated and returned unchanged.
func (k *Keyring) Rewrap(ctx context.Context, tenantID string, ciphertext, aad []byte) (*Rewrapped, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Rewrap", Field: "tenant ID"}
	}
	old, err := parseCiphertext(ciphertext, "")
	if err != nil {
		return nil, err
	}
	from := old.version
	rec, err := k.loadForUse(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	plaintext, err := k.open(ctx, tenantID, rec, old, aad)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(plaintext)
	if from == rec.Current {
		return &Rewrapped{Ciphertext: ciphertext, FromVersion: from, ToVersion: from}, nil
	}
	cur := rec.find(rec.Current)
	key, err := k.unwrapKey(ctx, tenantID, cur)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(key)
	ct, err := seal(tenantID, cur, key, plaintext, aad)
	if err != nil {
		return nil, err
	}
	return &Rewrapped{Ciphertext: ct, FromVersion: from, ToVersion: rec.Current}, nil
}

// Rotate adds a new key version and makes it current. Earlier versions keep
// decrypting until retired. A tenant with no keyring gets version 1.
func (k *Keyring) Rotate(ctx context.Context, tenantID string) (*Status, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Rotate", Field: "tenant ID"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, err := k.update(ctx, tenantID, store, func(rec *keyringRecord) (bool, error) {
		if len(rec.Versions) == 0 {
			return k.ensureVersion(ctx, tenantID, rec)
		}
		return true, k.addVersion(ctx, tenantID, rec)
	})
	if err != nil {
		return nil, err
	}
	return rec.status(tenantID), nil
}

// Retire destroys the key of an old version. Ciphertexts under it can no
// longer be decrypted or rewrapped, so rewrap them first. The current
// version is refused; retiring an already retired version succeeds.
func (k *Keyring) Retire(ctx context.Context, tenantID string, version uint64) (*Status, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Retire", Field: "tenant ID"}
	}
	if version == 0 {
		return nil, &InvalidInputError{Op: "Retire", Field: "version"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, err := k.update(ctx, tenantID, store, func(rec *keyringRecord) (bool, error) {
		v := rec.find(version)
		switch {
		case v == nil:
			return false, &UnknownVersionError{TenantID: tenantID, Version: version}
		case version == rec.Current:
			return false, &RetireCurrentVersionError{TenantID: tenantID, Version: version}
		case v.RetiredAt != nil:
			return false, nil
		}
		secure.Wipe(v.WrappedKey)
		v.WrappedKey = nil
		v.ProviderID = ""
		v.KeyRef = ""
		at := k.now()
		v.RetiredAt = &at
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return rec.status(tenantID), nil
}

// Status reports the tenant's keyring versions. A tenant with no keyring
// reports Current 0 and no versions.
func (k *Keyring) Status(ctx context.Context, tenantID string) (*Status, error) {
	if tenantID == "" {
		return nil, &InvalidInputError{Op: "Status", Field: "tenant ID"}
	}
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, _, err := k.read(ctx, tenantID, store)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return &Status{TenantID: tenantID, Algorithm: k.newVersionAEAD()}, nil
	}
	return rec.status(tenantID), nil
}

// store resolves the tenant's store and requires the atomic verbs.
func (k *Keyring) store(ctx context.Context, tenantID string) (kvstore.AtomicKVStore, error) {
	s, err := k.resolver.Resolve(ctx, tenantID)
	if err != nil {
		return nil, &KeyringUnavailableError{TenantID: tenantID, Err: err}
	}
	atomic, ok := s.(kvstore.AtomicKVStore)
	if !ok {
		return nil, &KeyringUnavailableError{TenantID: tenantID, Err: &AtomicStoreRequiredError{}}
	}
	return atomic, nil
}

// loadForUse resolves and reads the tenant's record for Decrypt and Rewrap. A
// missing record is reported as an unknown version by the caller's open.
func (k *Keyring) loadForUse(ctx context.Context, tenantID string) (*keyringRecord, error) {
	store, err := k.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	rec, _, err := k.read(ctx, tenantID, store)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return &keyringRecord{Format: recordFormat}, nil
	}
	return rec, nil
}

// load reads and decodes the record; nil means the tenant has none.
func (k *Keyring) load(ctx context.Context, tenantID string, store kvstore.KVStore) (*keyringRecord, error) {
	rec, _, err := k.read(ctx, tenantID, store)
	return rec, err
}

// read returns the decoded record and the raw bytes it decoded from; both
// are nil when the tenant has no keyring. A record stored in an earlier
// format is refused with *LegacyKeyringFormatError, checked BEFORE
// validate so the refusal names the real reason rather than the generic
// "unsupported record format" a format mismatch would otherwise report.
func (k *Keyring) read(ctx context.Context, tenantID string, store kvstore.KVStore) (*keyringRecord, []byte, error) {
	return k.readAt(ctx, tenantID, store, "")
}

// readAt is read for the record of keyName: the default keyring when
// keyName is empty, otherwise the named key (named.go).
func (k *Keyring) readAt(ctx context.Context, tenantID string, store kvstore.KVStore, keyName string) (*keyringRecord, []byte, error) {
	raw, err := store.Get(ctx, recordKey(keyName))
	if err != nil {
		return nil, nil, &StoreError{TenantID: tenantID, Op: "read", Err: err}
	}
	if raw == nil {
		return nil, nil, nil
	}
	// KVStore.Get does not promise caller-owned bytes, and a store may lend
	// its own buffer; update wipes raw after its swap, so raw is a copy.
	raw = bytes.Clone(raw)
	rec, err := decodeRecord(tenantID, keyName, raw)
	if err != nil {
		return nil, nil, err
	}
	return rec, raw, nil
}

// decodeRecord decodes and checks the record stored for keyName. A record
// whose own name is not keyName -- a named record copied under another name,
// or a default keyring record carrying a name or a named key's state -- is
// refused as corrupt rather than used.
func decodeRecord(tenantID, keyName string, raw []byte) (*keyringRecord, error) {
	var rec keyringRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
	}
	if rec.Format >= legacyRecordFormat && rec.Format < recordFormat {
		return nil, &LegacyKeyringFormatError{TenantID: tenantID, Format: rec.Format}
	}
	if rec.Name != keyName {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: &recordShapeError{reason: "record names key " + strconv.Quote(rec.Name) + ", stored as " + strconv.Quote(keyName)}}
	}
	if keyName == "" && (rec.DisabledAt != nil || rec.DestroyedAt != nil) {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: &recordShapeError{reason: "default keyring record carries a named key's state"}}
	}
	if err := rec.validate(); err != nil {
		return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
	}
	return &rec, nil
}

// update applies mutate to the current record and writes it back with a
// compare-and-swap (or a create-if-absent when there is no record), retrying
// on a lost race. mutate reports whether it changed the record; an unchanged
// record is returned without a write.
func (k *Keyring) update(ctx context.Context, tenantID string, store kvstore.AtomicKVStore, mutate func(*keyringRecord) (bool, error)) (*keyringRecord, error) {
	return k.updateAt(ctx, tenantID, store, "", mutate)
}

// updateAt is update for the record of keyName (see readAt). mutate sees an
// empty record, with no versions, when none is stored.
func (k *Keyring) updateAt(ctx context.Context, tenantID string, store kvstore.AtomicKVStore, keyName string, mutate func(*keyringRecord) (bool, error)) (*keyringRecord, error) {
	return k.updateBy(ctx, tenantID, store, keyName, store.CompareAndSwap, mutate)
}

// updateBy is updateAt writing over a stored record with swap in place of the
// store's CompareAndSwap, whose contract swap keeps.
func (k *Keyring) updateBy(ctx context.Context, tenantID string, store kvstore.AtomicKVStore, keyName string,
	swap func(ctx context.Context, key string, expected, next []byte) (bool, error), mutate func(*keyringRecord) (bool, error),
) (*keyringRecord, error) {
	key := recordKey(keyName)
	for attempt := 0; attempt < maxUpdateAttempts; attempt++ {
		rec, raw, err := k.readAt(ctx, tenantID, store, keyName)
		if err != nil {
			return nil, err
		}
		if rec == nil {
			rec = &keyringRecord{Format: recordFormat}
		}
		changed, err := mutate(rec)
		if err != nil {
			return nil, err
		}
		if !changed {
			return rec, nil
		}
		next, err := json.Marshal(rec)
		if err != nil {
			return nil, &CorruptKeyringError{TenantID: tenantID, Err: err}
		}
		var written bool
		if raw == nil {
			written, err = store.PutIfAbsent(ctx, key, next)
		} else {
			written, err = swap(ctx, key, raw, next)
		}
		secure.Wipe(raw)
		secure.Wipe(next)
		if err != nil {
			return nil, &StoreError{TenantID: tenantID, Op: "write", Err: err}
		}
		if written {
			return rec, nil
		}
	}
	return nil, &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxUpdateAttempts}
}

// ensureVersion gives an empty record its first version.
func (k *Keyring) ensureVersion(ctx context.Context, tenantID string, rec *keyringRecord) (bool, error) {
	if len(rec.Versions) > 0 {
		return false, nil
	}
	return true, k.addVersion(ctx, tenantID, rec)
}

// newVersionAEAD is the AEAD a new keyring version uses.
func (k *Keyring) newVersionAEAD() string { return cmp.Or(k.algorithms.AEAD, Algorithm) }

// addVersion wraps a fresh random key for the selected algorithm under the
// configured provider and key reference and appends it as the new current
// version.
func (k *Keyring) addVersion(ctx context.Context, tenantID string, rec *keyringRecord) error {
	header, err := algparams.Header{AEAD: k.newVersionAEAD()}.MarshalBinary()
	if err != nil {
		return &CryptoError{Op: "name algorithm", Err: err}
	}
	wrapped, providerID, keyRef, err := k.wrapKey(ctx, tenantID, header)
	if err != nil {
		return err
	}
	next := rec.Current + 1
	rec.Versions = append(rec.Versions, versionRecord{
		Version:    next,
		Header:     header,
		WrappedKey: wrapped,
		ProviderID: providerID,
		KeyRef:     keyRef,
		CreatedAt:  k.now(),
	})
	rec.Current = next
	return nil
}

// recordShapeError explains why a decoded record is unusable.
type recordShapeError struct {
	reason string
}

func (e *recordShapeError) Error() string { return e.reason }

// validate checks the invariants every stored record must hold.
func (r *keyringRecord) validate() error {
	if r.Format != recordFormat {
		return &recordShapeError{reason: "unsupported record format"}
	}
	if len(r.Versions) == 0 {
		return &recordShapeError{reason: "record has no versions"}
	}
	if r.DestroyedAt != nil {
		// A destroyed named key is a tombstone: it must hold no key
		// material at all, and so has no usable current version.
		if r.find(r.Current) == nil {
			return &recordShapeError{reason: "current version is missing"}
		}
		for _, v := range r.Versions {
			if len(v.WrappedKey) != 0 || v.ProviderID != "" || v.KeyRef != "" {
				return &recordShapeError{reason: "destroyed key still holds key material"}
			}
		}
		return r.validateHeaders()
	}
	cur := r.find(r.Current)
	if cur == nil || cur.RetiredAt != nil || len(cur.WrappedKey) == 0 || cur.ProviderID == "" || cur.KeyRef == "" {
		return &recordShapeError{reason: "current version is missing or unusable"}
	}
	return r.validateHeaders()
}

// validateHeaders checks that every version, one without a key included,
// names an algorithm this build has.
func (r *keyringRecord) validateHeaders() error {
	for i := range r.Versions {
		if _, err := r.Versions[i].algorithm(); err != nil {
			return err
		}
	}
	return nil
}

// algorithm returns the algorithm header of the version's key.
func (v *versionRecord) algorithm() (algparams.Header, error) {
	h, rest, err := parseHeader(v.Header)
	if err != nil {
		return algparams.Header{}, err
	}
	if len(rest) != 0 {
		return algparams.Header{}, &algparams.MalformedHeaderError{Reason: "other bytes follow it in the record"}
	}
	return h, nil
}

// parseHeader reads the algorithm header b starts with and returns it with the
// bytes that follow it. A keyring key serves an AEAD and nothing else, so a
// header that names no AEAD, or another algorithm beside it, is refused.
func parseHeader(b []byte) (algparams.Header, []byte, error) {
	h, rest, err := algparams.Parse(b)
	if err != nil {
		return algparams.Header{}, nil, err
	}
	if h != (algparams.Header{AEAD: h.AEAD}) {
		return algparams.Header{}, nil, &algparams.MalformedHeaderError{Reason: "a tenant key names an AEAD alone"}
	}
	return h, rest, nil
}

// algorithm is the name of the AEAD the current version uses. validate has
// checked that there is such a version and that its header names one.
func (r *keyringRecord) algorithm() string {
	h, _ := r.find(r.Current).algorithm()
	return h.AEAD
}

// find returns the version record, or nil.
func (r *keyringRecord) find(version uint64) *versionRecord {
	for i := range r.Versions {
		if r.Versions[i].Version == version {
			return &r.Versions[i]
		}
	}
	return nil
}

// open authenticates and decrypts a ciphertext under the version it names,
// unwrapping that version's key through the configured keywrap.Provider
// first.
func (k *Keyring) open(ctx context.Context, tenantID string, rec *keyringRecord, ct *parsedCiphertext, aad []byte) ([]byte, error) {
	return k.openAs(ctx, tenantID, "", rec, ct, aad)
}

// openAs is open for the record of keyName, whose name the AEAD binds (see
// bindAAD). A ciphertext that names another algorithm than its key version is
// refused before the key is unwrapped, so a key only ever serves its own.
func (k *Keyring) openAs(ctx context.Context, tenantID, keyName string, rec *keyringRecord, ct *parsedCiphertext, aad []byte) ([]byte, error) {
	version := ct.version
	v := rec.find(version)
	if v == nil {
		return nil, &UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if v.RetiredAt != nil {
		return nil, &VersionRetiredError{TenantID: tenantID, Version: version}
	}
	if !bytes.Equal(ct.prefix[headerLen:], v.Header) {
		return nil, &AuthenticationFailedError{TenantID: tenantID, Version: version, Err: &recordShapeError{reason: "ciphertext and key version name different algorithms"}}
	}
	key, err := k.unwrapKey(ctx, tenantID, v)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(key)
	aead, err := ct.algorithm.NewAEAD(key)
	if err != nil {
		return nil, &CryptoError{Op: "decrypt", Err: err}
	}
	plaintext, err := aead.Open(nil, nil, ct.sealed, bindAAD(ct.prefix, tenantID, keyName, aad))
	if err != nil {
		return nil, &AuthenticationFailedError{TenantID: tenantID, Version: version, Err: err}
	}
	return plaintext, nil
}

// status projects the record without key material.
func (r *keyringRecord) status(tenantID string) *Status {
	st := &Status{TenantID: tenantID, Algorithm: r.algorithm(), Current: r.Current, KeyName: r.Name, DisabledAt: r.DisabledAt, DestroyedAt: r.DestroyedAt}
	st.Versions = make([]VersionInfo, 0, len(r.Versions))
	for _, v := range r.Versions {
		st.Versions = append(st.Versions, VersionInfo{
			Version:    v.Version,
			CreatedAt:  v.CreatedAt,
			RetiredAt:  v.RetiredAt,
			ProviderID: v.ProviderID,
			KeyRef:     v.KeyRef,
		})
	}
	return st
}

// seal encrypts plaintext under key, which is v's, and returns the ciphertext
// (see the layout above) naming v's version and algorithm.
func seal(tenantID string, v *versionRecord, key, plaintext, aad []byte) ([]byte, error) {
	return sealAs(tenantID, "", v, key, plaintext, aad)
}

// sealAs is seal for the record of keyName: the default keyring's format
// (ciphertextFormat) when keyName is empty, otherwise a named key's format
// (namedCiphertextFormat) with the name bound into the AEAD.
func sealAs(tenantID, keyName string, v *versionRecord, key, plaintext, aad []byte) ([]byte, error) {
	h, err := v.algorithm()
	if err != nil {
		return nil, &CryptoError{Op: "encrypt", Err: err}
	}
	aead, err := h.NewAEAD(key)
	if err != nil {
		return nil, &CryptoError{Op: "encrypt", Err: err}
	}
	prefix := make([]byte, headerLen, headerLen+len(v.Header)+len(plaintext)+aead.Overhead())
	copy(prefix, ciphertextMagic)
	prefix[4] = formatFor(keyName)
	binary.BigEndian.PutUint64(prefix[headerVersionOffset:], v.Version)
	prefix = append(prefix, v.Header...)
	return aead.Seal(prefix, nil, plaintext, bindAAD(prefix, tenantID, keyName, aad)), nil
}

// boundAAD is the additional data the AEAD authenticates: the ciphertext
// up to the AEAD output, the length-prefixed tenant ID and the caller's
// associated data.
func boundAAD(header []byte, tenantID string, aad []byte) []byte {
	out := make([]byte, 0, len(header)+2+len(tenantID)+len(aad))
	out = append(out, header...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(tenantID)))
	out = append(out, tenantID...)
	return append(out, aad...)
}

// bindAAD is boundAAD for the record of keyName. A named key's ciphertext
// also binds the length-prefixed key name, after the tenant ID and before
// the caller's associated data; the default keyring's is boundAAD unchanged.
func bindAAD(header []byte, tenantID, keyName string, aad []byte) []byte {
	if keyName == "" {
		return boundAAD(header, tenantID, aad)
	}
	out := make([]byte, 0, len(header)+2+len(tenantID)+2+len(keyName)+len(aad))
	out = append(out, header...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(tenantID)))
	out = append(out, tenantID...)
	out = binary.BigEndian.AppendUint16(out, uint16(len(keyName)))
	out = append(out, keyName...)
	return append(out, aad...)
}

// formatFor is the ciphertext format byte of keyName's record.
func formatFor(keyName string) byte {
	if keyName == "" {
		return ciphertextFormat
	}
	return namedCiphertextFormat
}

// parsedCiphertext is a ciphertext split into its parts, which alias it.
type parsedCiphertext struct {
	version   uint64
	algorithm algparams.Header
	// prefix is everything before the AEAD output; the stored form of
	// algorithm starts at headerLen.
	prefix []byte
	sealed []byte
}

// parseCiphertext splits a ciphertext of keyName's record. A ciphertext of the
// other domain (a named key's under the default keyring, or the reverse), or
// of a format without an algorithm header, is refused by its format byte
// before any key is touched.
func parseCiphertext(ciphertext []byte, keyName string) (*parsedCiphertext, error) {
	if len(ciphertext) < headerLen+gcmOverhead {
		return nil, &MalformedCiphertextError{Reason: "too short"}
	}
	if string(ciphertext[:4]) != ciphertextMagic {
		return nil, &MalformedCiphertextError{Reason: "not a tenant DEK ciphertext"}
	}
	if ciphertext[4] != formatFor(keyName) {
		return nil, &MalformedCiphertextError{Reason: "unsupported ciphertext format"}
	}
	version := binary.BigEndian.Uint64(ciphertext[headerVersionOffset:headerLen])
	if version == 0 {
		return nil, &MalformedCiphertextError{Reason: "zero key version"}
	}
	h, sealed, err := parseHeader(ciphertext[headerLen:])
	if err != nil {
		return nil, &ciphertextHeaderError{err: err}
	}
	if len(sealed) < gcmOverhead {
		return nil, &MalformedCiphertextError{Reason: "too short"}
	}
	return &parsedCiphertext{
		version:   version,
		algorithm: h,
		prefix:    ciphertext[:len(ciphertext)-len(sealed)],
		sealed:    sealed,
	}, nil
}

// ciphertextHeaderError is a *MalformedCiphertextError that also carries the
// typed reason its algorithm header was refused for.
type ciphertextHeaderError struct {
	err error
}

func (e *ciphertextHeaderError) malformed() *MalformedCiphertextError {
	return &MalformedCiphertextError{Reason: e.err.Error()}
}

func (e *ciphertextHeaderError) Error() string { return e.malformed().Error() }

// Unwrap returns both errors, for errors.Is and errors.As.
func (e *ciphertextHeaderError) Unwrap() []error { return []error{e.malformed(), e.err} }
