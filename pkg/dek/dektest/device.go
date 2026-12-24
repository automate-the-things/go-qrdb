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

// Package dektest provides a fake device-backed dek.Provider for tests.
package dektest

import (
	"bytes"
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
)

// handlePrefix marks a ciphertext this device issued.
const handlePrefix = "device-handle:"

// Device is a fake of a hardware-backed dek.Provider. It models a device that
// holds every tenant's key versions internally: the ciphertext a caller gets
// back is an opaque handle the device resolves, and no key bytes ever cross
// the dek.Provider interface -- which is what the fake proves the interface
// needs none of. It keeps the semantics a Provider promises: tenant and
// associated-data binding, rotation, rewrap without exposing plaintext, and
// irreversible retirement.
//
// It is safe for concurrent use.
type Device struct {
	mu      sync.Mutex
	tenants map[string]*tenantRing
	named   map[namedID]*namedRing
	sealed  map[string]sealedEntry
	next    uint64
	ops     []string
}

// namedID names one named key of one tenant.
type namedID struct {
	tenant string
	name   string
}

// namedRing is a named key: its versions and its one-way states.
type namedRing struct {
	ring      *tenantRing
	disabled  *time.Time
	destroyed *time.Time
}

type tenantRing struct {
	current  uint64
	created  map[uint64]time.Time
	retired  map[uint64]time.Time
	versions []uint64
}

type sealedEntry struct {
	tenant    string
	keyName   string
	version   uint64
	aad       []byte
	plaintext []byte
}

// Compile-time checks that the fake satisfies the seam.
var (
	_ dek.Provider      = (*Device)(nil)
	_ dek.NamedProvider = (*Device)(nil)
	_ dek.KeyRewrapper  = (*Device)(nil)
)

// New returns an empty Device.
func New() *Device {
	return &Device{tenants: map[string]*tenantRing{}, named: map[namedID]*namedRing{}, sealed: map[string]sealedEntry{}}
}

// Ops returns the operations the device served, in order, as "<op>:<tenant>".
// A test asserts through it that a request reached the device.
func (d *Device) Ops() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.ops...)
}

// ring returns the tenant's keyring, creating version 1 on first use. The
// caller holds d.mu.
func (d *Device) ring(tenantID string) *tenantRing {
	r, ok := d.tenants[tenantID]
	if !ok {
		r = d.newRing()
		d.tenants[tenantID] = r
	}
	return r
}

// newRing returns a keyring at version 1.
func (d *Device) newRing() *tenantRing {
	r := &tenantRing{created: map[uint64]time.Time{}, retired: map[uint64]time.Time{}}
	d.addVersion(r)
	return r
}

func (d *Device) addVersion(r *tenantRing) {
	r.current++
	r.versions = append(r.versions, r.current)
	r.created[r.current] = time.Now()
}

func (d *Device) status(tenantID string) *dek.Status {
	st := &dek.Status{TenantID: tenantID, Algorithm: "device"}
	r, ok := d.tenants[tenantID]
	if !ok {
		return st
	}
	ringStatus(st, r, false)
	return st
}

// ringStatus fills st's versions from r. A destroyed key's versions carry no
// provider ID or key reference, as a retired version's do not.
func ringStatus(st *dek.Status, r *tenantRing, destroyed bool) {
	st.Current = r.current
	for _, v := range r.versions {
		info := dek.VersionInfo{Version: v, CreatedAt: r.created[v]}
		if at, gone := r.retired[v]; gone {
			at := at
			info.RetiredAt = &at
		} else if !destroyed {
			info.ProviderID = "device"
			info.KeyRef = st.TenantID
		}
		st.Versions = append(st.Versions, info)
	}
}

// Status implements dek.Provider.
func (d *Device) Status(_ context.Context, tenantID string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "status:"+tenantID)
	if err := validTenant("Status", tenantID); err != nil {
		return nil, err
	}
	return d.status(tenantID), nil
}

// Rotate implements dek.Provider.
func (d *Device) Rotate(_ context.Context, tenantID string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "rotate:"+tenantID)
	if err := validTenant("Rotate", tenantID); err != nil {
		return nil, err
	}
	if r, ok := d.tenants[tenantID]; ok {
		d.addVersion(r)
	} else {
		d.ring(tenantID)
	}
	return d.status(tenantID), nil
}

// Retire implements dek.Provider.
func (d *Device) Retire(_ context.Context, tenantID string, version uint64) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "retire:"+tenantID)
	if err := validTenant("Retire", tenantID); err != nil {
		return nil, err
	}
	if version == 0 {
		return nil, &dek.InvalidInputError{Op: "Retire", Field: "version"}
	}
	r := d.ring(tenantID)
	if version == r.current {
		return nil, &dek.RetireCurrentVersionError{TenantID: tenantID, Version: version}
	}
	if _, ok := r.created[version]; !ok {
		return nil, &dek.UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if _, gone := r.retired[version]; !gone {
		r.retired[version] = time.Now()
		for h, e := range d.sealed {
			if e.tenant == tenantID && e.keyName == "" && e.version == version {
				delete(d.sealed, h)
			}
		}
	}
	return d.status(tenantID), nil
}

// Encrypt implements dek.Provider.
func (d *Device) Encrypt(_ context.Context, tenantID string, plaintext, aad []byte) (*dek.Sealed, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "encrypt:"+tenantID)
	if err := validTenant("Encrypt", tenantID); err != nil {
		return nil, err
	}
	r := d.ring(tenantID)
	return &dek.Sealed{Ciphertext: d.seal(tenantID, r.current, plaintext, aad), Version: r.current}, nil
}

// seal stores plaintext on the device and returns its handle. The caller holds
// d.mu.
func (d *Device) seal(tenantID string, version uint64, plaintext, aad []byte) []byte {
	return d.sealAs(tenantID, "", version, plaintext, aad)
}

// sealAs is seal under keyName (empty for the default keyring). The caller
// holds d.mu.
func (d *Device) sealAs(tenantID, keyName string, version uint64, plaintext, aad []byte) []byte {
	d.next++
	handle := handlePrefix + strconv.FormatUint(d.next, 10)
	d.sealed[handle] = sealedEntry{
		tenant:    tenantID,
		keyName:   keyName,
		version:   version,
		aad:       append([]byte(nil), aad...),
		plaintext: append([]byte(nil), plaintext...),
	}
	return []byte(handle)
}

// open resolves a handle for tenantID, keyName (empty for the default
// keyring) and aad. The caller holds d.mu.
func (d *Device) open(tenantID, keyName string, ciphertext, aad []byte) (sealedEntry, error) {
	handle := string(ciphertext)
	if !strings.HasPrefix(handle, handlePrefix) {
		return sealedEntry{}, &dek.MalformedCiphertextError{Reason: "not a device ciphertext"}
	}
	e, ok := d.sealed[handle]
	if !ok {
		return sealedEntry{}, &dek.AuthenticationFailedError{TenantID: tenantID}
	}
	if e.tenant != tenantID || e.keyName != keyName || !bytes.Equal(e.aad, aad) {
		return sealedEntry{}, &dek.AuthenticationFailedError{TenantID: tenantID, Version: e.version}
	}
	return e, nil
}

// Decrypt implements dek.Provider.
func (d *Device) Decrypt(_ context.Context, tenantID string, ciphertext, aad []byte) (*dek.Opened, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "decrypt:"+tenantID)
	if err := validTenant("Decrypt", tenantID); err != nil {
		return nil, err
	}
	e, err := d.open(tenantID, "", ciphertext, aad)
	if err != nil {
		return nil, err
	}
	return &dek.Opened{Plaintext: append([]byte(nil), e.plaintext...), Version: e.version}, nil
}

// Rewrap implements dek.Provider.
func (d *Device) Rewrap(_ context.Context, tenantID string, ciphertext, aad []byte) (*dek.Rewrapped, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "rewrap:"+tenantID)
	if err := validTenant("Rewrap", tenantID); err != nil {
		return nil, err
	}
	e, err := d.open(tenantID, "", ciphertext, aad)
	if err != nil {
		return nil, err
	}
	r := d.ring(tenantID)
	// The plaintext moves from one device slot to another and never leaves it.
	out := d.seal(tenantID, r.current, e.plaintext, aad)
	return &dek.Rewrapped{Ciphertext: out, FromVersion: e.version, ToVersion: r.current}, nil
}

// validTenant refuses an empty tenant ID as the software keyring does, so
// a test on the device sees the keyring's *dek.InvalidInputError.
func validTenant(op, tenantID string) error {
	if tenantID == "" {
		return &dek.InvalidInputError{Op: op, Field: "tenant ID"}
	}
	return nil
}

// validKeyName is the key-name rule dek.NamedProvider documents: 1 to 128
// bytes of [A-Za-z0-9._-], starting with a letter or digit.
func validKeyName(op, keyName string) error {
	if keyName == "" {
		return &dek.InvalidInputError{Op: op, Field: "key name"}
	}
	ok := len(keyName) <= 128
	for i := 0; ok && i < len(keyName); i++ {
		c := keyName[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		ok = alnum || (i > 0 && (c == '.' || c == '_' || c == '-'))
	}
	if !ok {
		return &dek.InvalidInputError{Op: op, Field: "key name", Reason: "is not a valid key name"}
	}
	return nil
}

// namedKey returns the tenant's named key after checking the name, or
// *dek.UnknownKeyError. The caller holds d.mu.
func (d *Device) namedKey(op, tenantID, keyName string) (*namedRing, error) {
	if err := validTenant(op, tenantID); err != nil {
		return nil, err
	}
	if err := validKeyName(op, keyName); err != nil {
		return nil, err
	}
	n, ok := d.named[namedID{tenantID, keyName}]
	if !ok {
		return nil, &dek.UnknownKeyError{TenantID: tenantID, KeyName: keyName}
	}
	return n, nil
}

// usableKey is namedKey that also refuses a destroyed or disabled key. The
// caller holds d.mu.
func (d *Device) usableKey(op, tenantID, keyName string) (*namedRing, error) {
	n, err := d.namedKey(op, tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if n.destroyed != nil {
		return nil, &dek.KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
	}
	if n.disabled != nil {
		return nil, &dek.KeyDisabledError{TenantID: tenantID, KeyName: keyName, DisabledAt: *n.disabled}
	}
	return n, nil
}

// copyTime returns a pointer to a copy of *t, or nil: a response never
// shares a timestamp the device keeps, so a caller that changes one cannot
// change the device's state.
func copyTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

// namedStatus reports n. The caller holds d.mu.
func namedStatus(tenantID, keyName string, n *namedRing) *dek.Status {
	st := &dek.Status{TenantID: tenantID, Algorithm: "device", KeyName: keyName, DisabledAt: copyTime(n.disabled), DestroyedAt: copyTime(n.destroyed)}
	ringStatus(st, n.ring, n.destroyed != nil)
	return st
}

// CreateKey implements dek.NamedProvider.
func (d *Device) CreateKey(_ context.Context, tenantID, keyName string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "create-key:"+tenantID)
	if err := validTenant("CreateKey", tenantID); err != nil {
		return nil, err
	}
	if err := validKeyName("CreateKey", keyName); err != nil {
		return nil, err
	}
	id := namedID{tenantID, keyName}
	if _, taken := d.named[id]; taken {
		return nil, &dek.KeyExistsError{TenantID: tenantID, KeyName: keyName}
	}
	n := &namedRing{ring: d.newRing()}
	d.named[id] = n
	return namedStatus(tenantID, keyName, n), nil
}

// KeyStatus implements dek.NamedProvider.
func (d *Device) KeyStatus(_ context.Context, tenantID, keyName string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "key-status:"+tenantID)
	n, err := d.namedKey("KeyStatus", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	return namedStatus(tenantID, keyName, n), nil
}

// ListKeys implements dek.NamedProvider.
func (d *Device) ListKeys(_ context.Context, tenantID string) ([]dek.KeyInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "list-keys:"+tenantID)
	if err := validTenant("ListKeys", tenantID); err != nil {
		return nil, err
	}
	keys := []dek.KeyInfo{}
	for id, n := range d.named {
		if id.tenant != tenantID {
			continue
		}
		ki := dek.KeyInfo{
			TenantID: tenantID, Name: id.name, Algorithm: "device", Current: n.ring.current,
			CreatedAt: n.ring.created[1], DisabledAt: copyTime(n.disabled), DestroyedAt: copyTime(n.destroyed),
		}
		if n.destroyed == nil {
			ki.ProviderID, ki.KeyRef = "device", tenantID
		}
		keys = append(keys, ki)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Name < keys[j].Name })
	return keys, nil
}

// RotateKey implements dek.NamedProvider.
func (d *Device) RotateKey(_ context.Context, tenantID, keyName string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "rotate-key:"+tenantID)
	n, err := d.usableKey("RotateKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	d.addVersion(n.ring)
	return namedStatus(tenantID, keyName, n), nil
}

// DisableKey implements dek.NamedProvider.
func (d *Device) DisableKey(_ context.Context, tenantID, keyName string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "disable-key:"+tenantID)
	n, err := d.namedKey("DisableKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if n.destroyed != nil {
		return nil, &dek.KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
	}
	if n.disabled == nil {
		at := time.Now()
		n.disabled = &at
	}
	return namedStatus(tenantID, keyName, n), nil
}

// DestroyKey implements dek.NamedProvider. The key's sealed entries are
// dropped, so its ciphertexts never open again.
func (d *Device) DestroyKey(_ context.Context, tenantID, keyName string) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "destroy-key:"+tenantID)
	n, err := d.namedKey("DestroyKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if n.destroyed == nil {
		at := time.Now()
		n.destroyed = &at
		for h, e := range d.sealed {
			if e.tenant == tenantID && e.keyName == keyName {
				delete(d.sealed, h)
			}
		}
	}
	return namedStatus(tenantID, keyName, n), nil
}

// RewrapKey implements dek.KeyRewrapper. The device holds its keys itself, so
// moving one to another wrapping key changes nothing a caller can see: the
// call checks the version is there to rewrap and reports the key's status.
func (d *Device) RewrapKey(_ context.Context, tenantID, keyName string, version uint64) (*dek.Status, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "rewrap-key:"+tenantID)
	if err := validTenant("RewrapKey", tenantID); err != nil {
		return nil, err
	}
	if version == 0 {
		return nil, &dek.InvalidInputError{Op: "RewrapKey", Field: "version"}
	}
	if keyName == "" {
		if err := rewrappable(tenantID, version, d.tenants[tenantID]); err != nil {
			return nil, err
		}
		return d.status(tenantID), nil
	}
	n, err := d.namedKey("RewrapKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	if n.destroyed != nil {
		return nil, &dek.KeyDestroyedError{TenantID: tenantID, KeyName: keyName}
	}
	if err := rewrappable(tenantID, version, n.ring); err != nil {
		return nil, err
	}
	return namedStatus(tenantID, keyName, n), nil
}

// rewrappable refuses a version r does not hold, or holds retired. r is nil
// for a tenant with no default keyring.
func rewrappable(tenantID string, version uint64, r *tenantRing) error {
	if r == nil {
		return &dek.UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if _, ok := r.created[version]; !ok {
		return &dek.UnknownVersionError{TenantID: tenantID, Version: version}
	}
	if _, gone := r.retired[version]; gone {
		return &dek.VersionRetiredError{TenantID: tenantID, Version: version}
	}
	return nil
}

// EncryptKey implements dek.NamedProvider.
func (d *Device) EncryptKey(_ context.Context, tenantID, keyName string, plaintext, aad []byte) (*dek.Sealed, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "encrypt-key:"+tenantID)
	n, err := d.usableKey("EncryptKey", tenantID, keyName)
	if err != nil {
		return nil, err
	}
	return &dek.Sealed{Ciphertext: d.sealAs(tenantID, keyName, n.ring.current, plaintext, aad), Version: n.ring.current}, nil
}

// DecryptKey implements dek.NamedProvider.
func (d *Device) DecryptKey(_ context.Context, tenantID, keyName string, ciphertext, aad []byte) (*dek.Opened, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ops = append(d.ops, "decrypt-key:"+tenantID)
	if _, err := d.usableKey("DecryptKey", tenantID, keyName); err != nil {
		return nil, err
	}
	e, err := d.open(tenantID, keyName, ciphertext, aad)
	if err != nil {
		return nil, err
	}
	return &dek.Opened{Plaintext: append([]byte(nil), e.plaintext...), Version: e.version}, nil
}
