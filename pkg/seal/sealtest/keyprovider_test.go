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

package sealtest

import (
	"bytes"
	"context"
	"crypto/cipher"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var testKeyRequest = seal.BarrierKeyRequest{
	Barrier: "tenant/acme", NodeID: "n1", StrategyID: "test-kms", KeyRef: "key/acme", Epoch: 1,
}

// TestKeyProvider_AllowRefuseTakeDown answers each release state with its
// outcome, and an allowed request after a refusal releases the same key.
func TestKeyProvider_AllowRefuseTakeDown(t *testing.T) {
	ctx := context.Background()
	p := NewKeyProvider()

	first, err := p.BarrierStrategy(ctx, testKeyRequest)
	if err != nil {
		t.Fatalf("allowed: %v", err)
	}
	if first.Credential != seal.CredentialNone || first.Custody != seal.CustodyOwner {
		t.Fatalf("terms = %v/%v, want none/owner", first.Credential, first.Custody)
	}
	if err := first.CheckProtected(testKeyRequest); err != nil {
		t.Fatalf("released strategy is not protected: %v", err)
	}
	if first.Strategy.ID() != "test-kms" {
		t.Fatalf("strategy ID = %q", first.Strategy.ID())
	}

	p.Refuse("pcr 7 changed")
	_, err = p.BarrierStrategy(ctx, testKeyRequest)
	var refused *seal.BarrierKeyRefusedError
	if !errors.As(err, &refused) || refused.Reason != "pcr 7 changed" || refused.Barrier != "tenant/acme" {
		t.Fatalf("refused: %v", err)
	}

	p.TakeDown()
	_, err = p.BarrierStrategy(ctx, testKeyRequest)
	if !errors.Is(err, seal.ErrBarrierKeyUnavailable) || !errors.Is(err, ErrKeyProviderDown) {
		t.Fatalf("down: %v", err)
	}

	p.Allow()
	p.SetCustody(seal.CustodyPlatform)
	again := testKeyRequest
	again.Epoch = 2
	second, err := p.BarrierStrategy(ctx, again)
	if err != nil {
		t.Fatalf("allowed again: %v", err)
	}
	if second.Strategy != first.Strategy || p.Device(again) != first.Strategy {
		t.Fatal("a second release of the same key returned another strategy")
	}
	if second.Custody != seal.CustodyPlatform {
		t.Fatalf("custody = %v, want platform", second.Custody)
	}
	if got := len(p.Requests()); got != 4 {
		t.Fatalf("requests = %d, want 4", got)
	}
}

// TestKeyProvider_EachNodeItsOwnKey releases another key to another node, and
// answers a request without a key reference from the default provider in any
// state.
func TestKeyProvider_EachNodeItsOwnKey(t *testing.T) {
	ctx := context.Background()
	p := NewKeyProvider()
	other := testKeyRequest
	other.NodeID = "n2"

	a, err := p.BarrierStrategy(ctx, testKeyRequest)
	if err != nil {
		t.Fatal(err)
	}
	b, err := p.BarrierStrategy(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	if a.Strategy == b.Strategy {
		t.Fatal("two nodes got the same key")
	}

	p.TakeDown()
	byName, err := p.BarrierStrategy(ctx, seal.BarrierKeyRequest{Barrier: "tenant/acme", StrategyID: seal.StrategyPassphrase})
	if err != nil || byName.Credential != seal.CredentialPassphrase {
		t.Fatalf("by name: %+v, %v", byName, err)
	}
}

// TestDeviceStrategy_ProtectedRoundTrip seals from and unseals into protected
// memory, each counted as one device operation.
func TestDeviceStrategy_ProtectedRoundTrip(t *testing.T) {
	ctx := context.Background()
	d, err := NewDeviceStrategy("test-kms")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.SealRootKeyProtected(ctx, nil, seal.Credentials{}); err == nil {
		t.Fatal("a nil enclave sealed")
	}
	want := bytes.Repeat([]byte{7}, 32)
	alloc, err := enclave.ProcessAllocator()
	if err != nil {
		t.Fatal(err)
	}
	in, err := alloc.New(append([]byte(nil), want...))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Destroy() }()

	sealed, err := d.SealRootKeyProtected(ctx, in, seal.Credentials{})
	if err != nil {
		t.Fatalf("SealRootKeyProtected: %v", err)
	}
	out, err := d.UnsealRootKeyProtected(ctx, sealed, seal.Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKeyProtected: %v", err)
	}
	defer func() { _ = out.Destroy() }()
	if same, err := out.EqualTo(want); err != nil || !same {
		t.Fatalf("unsealed key differs: %v", err)
	}
	if d.Wraps() != 1 || d.Unwraps() != 1 {
		t.Fatalf("wraps/unwraps = %d/%d, want 1/1", d.Wraps(), d.Unwraps())
	}

	d.InjectFault(errors.New("unplugged"))
	if _, err := d.UnsealRootKeyProtected(ctx, sealed, seal.Credentials{}); err == nil {
		t.Fatal("a faulted device unsealed")
	}
}

// TestDeviceStrategy_ProtectedUnsealOpensInTheEnclave decrypts into an
// enclave the allocator reserved at the root key's length, so the key is
// never on the heap, and releases that reservation when the open fails to
// authenticate or the wrap is too short to hold a key.
func TestDeviceStrategy_ProtectedUnsealOpensInTheEnclave(t *testing.T) {
	ctx := context.Background()
	d, err := NewDeviceStrategy("test-kms")
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{9}, 32)
	sealed, err := d.SealRootKey(ctx, append([]byte(nil), want...), seal.Credentials{})
	if err != nil {
		t.Fatalf("SealRootKey: %v", err)
	}
	alloc, err := enclave.ProcessAllocator()
	if err != nil {
		t.Fatal(err)
	}

	before := alloc.InUse()
	out, err := d.UnsealRootKeyProtected(ctx, sealed, seal.Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKeyProtected: %v", err)
	}
	if got := alloc.InUse() - before; got != enclave.LockedSize(len(want)) || out.Size() != len(want) {
		t.Fatalf("reserved %d bytes for a %d-byte enclave, want %d for %d", got, out.Size(), enclave.LockedSize(len(want)), len(want))
	}
	if same, err := out.EqualTo(want); err != nil || !same {
		t.Fatalf("unsealed key differs: %v", err)
	}
	if err := out.Destroy(); err != nil {
		t.Fatalf("Destroy: %v", err)
	}

	tampered := *sealed
	tampered.Ciphertext = append([]byte(nil), sealed.Ciphertext...)
	tampered.Ciphertext[len(tampered.Ciphertext)-1] ^= 1
	short := seal.SealedRootKey{Strategy: sealed.Strategy, Version: sealed.Version, Ciphertext: sealed.Ciphertext[:4]}
	for name, bad := range map[string]*seal.SealedRootKey{"tampered": &tampered, "short": &short} {
		before := alloc.InUse()
		if got, err := d.UnsealRootKeyProtected(ctx, bad, seal.Credentials{}); !errors.Is(err, seal.ErrDecryptionFailed) || got != nil {
			t.Fatalf("%s: UnsealRootKeyProtected = %v, %v; want ErrDecryptionFailed and no enclave", name, got, err)
		}
		if after := alloc.InUse(); after != before {
			t.Fatalf("%s: a failed open left %d bytes reserved", name, after-before)
		}
	}
}

// openRecordingAEAD wraps a device's AEAD and records where its last
// successful Open wrote the plaintext.
type openRecordingAEAD struct {
	cipher.AEAD
	wrote *byte
}

func (a *openRecordingAEAD) Open(dst, nonce, ciphertext, additionalData []byte) ([]byte, error) {
	out, err := a.AEAD.Open(dst, nonce, ciphertext, additionalData)
	if err == nil && len(out) > 0 {
		a.wrote = &out[0]
	}
	return out, err
}

// TestDeviceStrategy_ProtectedUnsealDecryptsIntoTheReturnedEnclave holds the
// device's AEAD to writing the root key into the memory of the enclave the
// unseal returns: a device that decrypted on the heap and copied the key in,
// or opened into one enclave and returned another, fails here.
func TestDeviceStrategy_ProtectedUnsealDecryptsIntoTheReturnedEnclave(t *testing.T) {
	ctx := context.Background()
	d, err := NewDeviceStrategy("test-kms")
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte{7}, 32)
	sealed, err := d.SealRootKey(ctx, append([]byte(nil), want...), seal.Credentials{})
	if err != nil {
		t.Fatalf("SealRootKey: %v", err)
	}
	recorder := &openRecordingAEAD{AEAD: d.aead}
	d.aead = recorder

	out, err := d.UnsealRootKeyProtected(ctx, sealed, seal.Credentials{})
	if err != nil {
		t.Fatalf("UnsealRootKeyProtected: %v", err)
	}
	t.Cleanup(func() { _ = out.Destroy() })
	var held *byte
	if err := out.WithBytes(func(view []byte) error {
		if len(view) > 0 {
			held = &view[0]
		}
		return nil
	}); err != nil {
		t.Fatalf("WithBytes: %v", err)
	}
	if recorder.wrote == nil || held == nil || recorder.wrote != held {
		t.Fatalf("Open wrote the root key at %p, want into the returned enclave's memory at %p", recorder.wrote, held)
	}
	if same, err := out.EqualTo(want); err != nil || !same {
		t.Fatalf("unsealed key differs: %v", err)
	}
}
