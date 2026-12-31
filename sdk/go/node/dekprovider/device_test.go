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

package dekprovider_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
)

const deviceAlgorithm = "example-device-aes-256-gcm"

// device is a tenant DEK provider as a layer above writes one: it holds every
// tenant's keys itself and hands out ciphertexts, plaintexts and statuses.
type device struct {
	mu    sync.Mutex
	rings map[ringID]*ring
	calls []string
	// loseRewrap makes the next RewrapKey lose to another writer.
	loseRewrap bool
}

var (
	_ sdk.DEKProvider      = (*device)(nil)
	_ sdk.DEKNamedProvider = (*device)(nil)
	_ sdk.DEKKeyRewrapper  = (*device)(nil)
)

// ringID names one key: the tenant, and the key's name, empty for the
// tenant's default keyring.
type ringID struct{ tenant, name string }

type ring struct {
	versions    []keyVersion
	disabledAt  *time.Time
	destroyedAt *time.Time
}

type keyVersion struct {
	key       []byte
	keyRef    string
	retiredAt *time.Time
}

func (r *ring) current() uint64 { return uint64(len(r.versions)) }

var (
	created = time.Unix(1700000000, 0).UTC()
	changed = created.Add(time.Hour)
	keyName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

func newDevice() *device { return &device{rings: map[ringID]*ring{}} }

// enter locks the device for one call and records the call.
func (d *device) enter(call string) (leave func()) {
	d.mu.Lock()
	d.calls = append(d.calls, call)
	return d.mu.Unlock
}

func (d *device) seen() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls)
}

// keyring returns the tenant's default keyring, empty until its first use.
func (d *device) keyring(tenantID string) *ring {
	id := ringID{tenant: tenantID}
	if d.rings[id] == nil {
		d.rings[id] = &ring{}
	}
	return d.rings[id]
}

// named returns a named key that still has its material.
func (d *device) named(op string, id ringID) (*ring, error) {
	if !keyName.MatchString(id.name) {
		return nil, &sdk.DEKInvalidInputError{Op: op, Field: "key name", Reason: "is malformed"}
	}
	r := d.rings[id]
	if r == nil {
		return nil, &sdk.DEKUnknownKeyError{TenantID: id.tenant, KeyName: id.name}
	}
	if r.destroyedAt != nil {
		return nil, &sdk.DEKKeyDestroyedError{TenantID: id.tenant, KeyName: id.name}
	}
	return r, nil
}

// usable returns a named key that may encrypt, decrypt and rotate.
func (d *device) usable(op string, id ringID) (*ring, error) {
	r, err := d.named(op, id)
	if err != nil {
		return nil, err
	}
	if r.disabledAt != nil {
		return nil, &sdk.DEKKeyDisabledError{TenantID: id.tenant, KeyName: id.name, DisabledAt: *r.disabledAt}
	}
	return r, nil
}

func (r *ring) rotate() error {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	r.versions = append(r.versions, keyVersion{key: key, keyRef: "slot-1"})
	return nil
}

// version returns a version that still has its key.
func (r *ring) version(tenantID string, v uint64) (*keyVersion, error) {
	if v == 0 || v > r.current() {
		return nil, &sdk.DEKUnknownVersionError{TenantID: tenantID, Version: v}
	}
	kv := &r.versions[v-1]
	if kv.retiredAt != nil {
		return nil, &sdk.DEKVersionRetiredError{TenantID: tenantID, Version: v}
	}
	return kv, nil
}

func (r *ring) status(id ringID) *sdk.DEKStatus {
	st := &sdk.DEKStatus{
		TenantID: id.tenant, KeyName: id.name, Algorithm: deviceAlgorithm, Current: r.current(),
		DisabledAt: r.disabledAt, DestroyedAt: r.destroyedAt,
	}
	for i, kv := range r.versions {
		st.Versions = append(st.Versions, sdk.DEKVersionInfo{
			Version: uint64(i) + 1, CreatedAt: created, RetiredAt: kv.retiredAt,
			ProviderID: "example-device", KeyRef: kv.keyRef,
		})
	}
	return st
}

func gcm(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// bind is the associated data of one ciphertext: the tenant, the key's name
// and the caller's own, each of the first two behind its length.
func bind(id ringID, aad []byte) []byte {
	out := binary.AppendUvarint(nil, uint64(len(id.tenant)))
	out = append(out, id.tenant...)
	out = binary.AppendUvarint(out, uint64(len(id.name)))
	out = append(out, id.name...)
	return append(out, aad...)
}

// seal writes the version in 8 bytes, then the AEAD's output.
func (r *ring) seal(id ringID, plaintext, aad []byte) (*sdk.DEKSealed, error) {
	aead, err := gcm(r.versions[r.current()-1].key)
	if err != nil {
		return nil, err
	}
	out := binary.BigEndian.AppendUint64(nil, r.current())
	return &sdk.DEKSealed{Ciphertext: aead.Seal(out, nil, plaintext, bind(id, aad)), Version: r.current()}, nil
}

func (r *ring) open(id ringID, ciphertext, aad []byte) (*sdk.DEKOpened, error) {
	if len(ciphertext) < 8 {
		return nil, &sdk.DEKMalformedCiphertextError{Reason: "too short"}
	}
	v := binary.BigEndian.Uint64(ciphertext)
	kv, err := r.version(id.tenant, v)
	if err != nil {
		return nil, err
	}
	aead, err := gcm(kv.key)
	if err != nil {
		return nil, err
	}
	plaintext, err := aead.Open(nil, nil, ciphertext[8:], bind(id, aad))
	if err != nil {
		return nil, &sdk.DEKAuthenticationFailedError{TenantID: id.tenant, Version: v, Err: err}
	}
	return &sdk.DEKOpened{Plaintext: plaintext, Version: v}, nil
}

// The default keyring: sdk.DEKProvider.

func (d *device) Status(_ context.Context, tenantID string) (*sdk.DEKStatus, error) {
	defer d.enter("Status")()
	return d.keyring(tenantID).status(ringID{tenant: tenantID}), nil
}

func (d *device) Rotate(_ context.Context, tenantID string) (*sdk.DEKStatus, error) {
	defer d.enter("Rotate")()
	r := d.keyring(tenantID)
	if err := r.rotate(); err != nil {
		return nil, err
	}
	return r.status(ringID{tenant: tenantID}), nil
}

func (d *device) Retire(_ context.Context, tenantID string, version uint64) (*sdk.DEKStatus, error) {
	defer d.enter("Retire")()
	r := d.keyring(tenantID)
	kv, err := r.version(tenantID, version)
	if err != nil {
		return nil, err
	}
	if version == r.current() {
		return nil, &sdk.DEKRetireCurrentVersionError{TenantID: tenantID, Version: version}
	}
	kv.key, kv.retiredAt = nil, &changed
	return r.status(ringID{tenant: tenantID}), nil
}

func (d *device) Encrypt(_ context.Context, tenantID string, plaintext, aad []byte) (*sdk.DEKSealed, error) {
	defer d.enter("Encrypt")()
	r := d.keyring(tenantID)
	if r.current() == 0 {
		if err := r.rotate(); err != nil {
			return nil, err
		}
	}
	return r.seal(ringID{tenant: tenantID}, plaintext, aad)
}

func (d *device) Decrypt(_ context.Context, tenantID string, ciphertext, aad []byte) (*sdk.DEKOpened, error) {
	defer d.enter("Decrypt")()
	return d.keyring(tenantID).open(ringID{tenant: tenantID}, ciphertext, aad)
}

func (d *device) Rewrap(_ context.Context, tenantID string, ciphertext, aad []byte) (*sdk.DEKRewrapped, error) {
	defer d.enter("Rewrap")()
	r, id := d.keyring(tenantID), ringID{tenant: tenantID}
	opened, err := r.open(id, ciphertext, aad)
	if err != nil {
		return nil, err
	}
	if opened.Version == r.current() {
		return &sdk.DEKRewrapped{Ciphertext: ciphertext, FromVersion: opened.Version, ToVersion: opened.Version}, nil
	}
	sealed, err := r.seal(id, opened.Plaintext, aad)
	if err != nil {
		return nil, err
	}
	return &sdk.DEKRewrapped{Ciphertext: sealed.Ciphertext, FromVersion: opened.Version, ToVersion: sealed.Version}, nil
}

// The named keys: sdk.DEKNamedProvider.

func (d *device) CreateKey(_ context.Context, tenantID, name string) (*sdk.DEKStatus, error) {
	defer d.enter("CreateKey")()
	if !keyName.MatchString(name) {
		return nil, &sdk.DEKInvalidInputError{Op: "CreateKey", Field: "key name", Reason: "is malformed"}
	}
	id := ringID{tenantID, name}
	if d.rings[id] != nil {
		return nil, &sdk.DEKKeyExistsError{TenantID: tenantID, KeyName: name}
	}
	r := &ring{}
	if err := r.rotate(); err != nil {
		return nil, err
	}
	d.rings[id] = r
	return r.status(id), nil
}

func (d *device) KeyStatus(_ context.Context, tenantID, name string) (*sdk.DEKStatus, error) {
	defer d.enter("KeyStatus")()
	id := ringID{tenantID, name}
	r := d.rings[id]
	if r == nil {
		return nil, &sdk.DEKUnknownKeyError{TenantID: tenantID, KeyName: name}
	}
	return r.status(id), nil
}

func (d *device) ListKeys(_ context.Context, tenantID string) ([]sdk.DEKKeyInfo, error) {
	defer d.enter("ListKeys")()
	var keys []sdk.DEKKeyInfo
	for id, r := range d.rings {
		if id.tenant != tenantID || id.name == "" {
			continue
		}
		keys = append(keys, sdk.DEKKeyInfo{
			TenantID: tenantID, Name: id.name, Algorithm: deviceAlgorithm, Current: r.current(),
			CreatedAt: created, DisabledAt: r.disabledAt, DestroyedAt: r.destroyedAt,
		})
	}
	slices.SortFunc(keys, func(a, b sdk.DEKKeyInfo) int { return strings.Compare(a.Name, b.Name) })
	return keys, nil
}

func (d *device) RotateKey(_ context.Context, tenantID, name string) (*sdk.DEKStatus, error) {
	defer d.enter("RotateKey")()
	id := ringID{tenantID, name}
	r, err := d.usable("RotateKey", id)
	if err != nil {
		return nil, err
	}
	if err := r.rotate(); err != nil {
		return nil, err
	}
	return r.status(id), nil
}

func (d *device) DisableKey(_ context.Context, tenantID, name string) (*sdk.DEKStatus, error) {
	defer d.enter("DisableKey")()
	id := ringID{tenantID, name}
	r, err := d.named("DisableKey", id)
	if err != nil {
		return nil, err
	}
	r.disabledAt = &changed
	return r.status(id), nil
}

func (d *device) DestroyKey(_ context.Context, tenantID, name string) (*sdk.DEKStatus, error) {
	defer d.enter("DestroyKey")()
	id := ringID{tenantID, name}
	r, err := d.named("DestroyKey", id)
	if err != nil {
		return nil, err
	}
	for i := range r.versions {
		r.versions[i].key = nil
	}
	r.destroyedAt = &changed
	return r.status(id), nil
}

func (d *device) EncryptKey(_ context.Context, tenantID, name string, plaintext, aad []byte) (*sdk.DEKSealed, error) {
	defer d.enter("EncryptKey")()
	id := ringID{tenantID, name}
	r, err := d.usable("EncryptKey", id)
	if err != nil {
		return nil, err
	}
	return r.seal(id, plaintext, aad)
}

func (d *device) DecryptKey(_ context.Context, tenantID, name string, ciphertext, aad []byte) (*sdk.DEKOpened, error) {
	defer d.enter("DecryptKey")()
	id := ringID{tenantID, name}
	r, err := d.usable("DecryptKey", id)
	if err != nil {
		return nil, err
	}
	return r.open(id, ciphertext, aad)
}

// The wrapping key: sdk.DEKKeyRewrapper. This device wraps only its named
// keys; the default keyring's keys sit in the device unwrapped.
func (d *device) RewrapKey(_ context.Context, tenantID, name string, version uint64) (*sdk.DEKStatus, error) {
	defer d.enter("RewrapKey")()
	if name == "" {
		return nil, &sdk.DEKUnsupportedError{Op: "RewrapKey"}
	}
	id := ringID{tenantID, name}
	r, err := d.named("RewrapKey", id)
	if err != nil {
		return nil, err
	}
	kv, err := r.version(tenantID, version)
	if err != nil {
		return nil, err
	}
	if d.loseRewrap {
		d.loseRewrap = false
		return nil, &sdk.DEKConcurrentUpdateError{TenantID: tenantID, Attempts: 1}
	}
	kv.keyRef = "slot-2"
	return r.status(id), nil
}
