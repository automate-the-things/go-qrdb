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

package ownerkey

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

type vector struct {
	Name           string `json:"name"`
	Secret         string `json:"secret"`
	Salt           string `json:"salt"`
	Barrier        string `json:"barrier"`
	Node           string `json:"node"`
	Entry          string `json:"entry"`
	Algorithms     string `json:"algorithms"`
	KEK            string `json:"kek"`
	AssociatedData string `json:"associated_data"`
	RootKey        string `json:"root_key"`
	Ciphertext     string `json:"ciphertext"`
}

func (v vector) binding(t *testing.T) Binding {
	t.Helper()
	return Binding{Barrier: v.Barrier, Node: v.Node, Entry: unhex(t, v.Entry)}
}

func (v vector) wrap(t *testing.T) Wrap {
	t.Helper()
	return Wrap{
		Entry: unhex(t, v.Entry), Algorithms: unhex(t, v.Algorithms),
		Salt: unhex(t, v.Salt), Ciphertext: unhex(t, v.Ciphertext),
	}
}

func readVectors(t *testing.T) []vector {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors []vector
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors) == 0 {
		t.Fatal("no vectors")
	}
	return vectors
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	out, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// protect moves key to protected memory.
func protect(t *testing.T, key []byte) *secure.Buffer {
	t.Helper()
	buf, err := secure.NewBufferFromBytes(key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(buf.Destroy)
	return buf
}

func randomKey(t *testing.T, size int) *secure.Buffer {
	t.Helper()
	key := make([]byte, size)
	_, _ = rand.Read(key)
	return protect(t, key)
}

func wantKey(t *testing.T, got *secure.Buffer, want []byte) {
	t.Helper()
	if err := got.WithBytes(func(key []byte) error {
		if !bytes.Equal(key, want) {
			t.Error("the wrap opened to another root key")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestVectors derives, binds and opens every shared vector, and opens a wrap
// Seal made of the same inputs.
func TestVectors(t *testing.T) {
	for _, v := range readVectors(t) {
		t.Run(v.Name, func(t *testing.T) {
			wrap, binding := v.wrap(t), v.binding(t)
			secret := protect(t, unhex(t, v.Secret))
			if err := withKEK(secret, wrap, binding, func(_ algparams.Header, kek []byte) error {
				if !bytes.Equal(kek, unhex(t, v.KEK)) {
					t.Error("another wrapping key than the vector's")
				}
				return nil
			}); err != nil {
				t.Fatalf("derive the wrapping key: %v", err)
			}
			if !bytes.Equal(binding.associatedData(wrap.Algorithms), unhex(t, v.AssociatedData)) {
				t.Error("other associated data than the vector's")
			}
			rootKey, err := Open(secret, wrap, binding)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer rootKey.Destroy()
			wantKey(t, rootKey, unhex(t, v.RootKey))

			made, err := Seal(secret, rootKey, wrap.Salt, wrap.Algorithms, binding)
			if err != nil {
				t.Fatalf("Seal: %v", err)
			}
			if bytes.Equal(made.Ciphertext, wrap.Ciphertext) {
				t.Error("Seal used the nonce of the vector")
			}
			again, err := Open(secret, made, binding)
			if err != nil {
				t.Fatalf("Open what Seal made: %v", err)
			}
			defer again.Destroy()
			wantKey(t, again, unhex(t, v.RootKey))
		})
	}
}

// TestOpen_BoundToEveryInput changes one input of a vector at a time.
func TestOpen_BoundToEveryInput(t *testing.T) {
	v := readVectors(t)[0]
	flip := func(b []byte) []byte {
		b = bytes.Clone(b)
		b[len(b)-1] ^= 1
		return b
	}
	for name, change := range map[string]func(secret *[]byte, w *Wrap, b *Binding){
		"another secret":     func(secret *[]byte, _ *Wrap, _ *Binding) { *secret = flip(*secret) },
		"another salt":       func(_ *[]byte, w *Wrap, _ *Binding) { w.Salt = flip(w.Salt) },
		"another barrier":    func(_ *[]byte, _ *Wrap, b *Binding) { b.Barrier = "tenant/other" },
		"another node":       func(_ *[]byte, _ *Wrap, b *Binding) { b.Node = "node-2" },
		"another entry":      func(_ *[]byte, _ *Wrap, b *Binding) { b.Entry = flip(b.Entry) },
		"another ciphertext": func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = flip(w.Ciphertext) },
		"a cut ciphertext":   func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = w.Ciphertext[1:] },
		"no ciphertext":      func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = nil },
	} {
		secret, wrap, binding := unhex(t, v.Secret), v.wrap(t), v.binding(t)
		change(&secret, &wrap, &binding)
		rootKey, err := Open(protect(t, secret), wrap, binding)
		var refused *OpenError
		if !errors.As(err, &refused) || rootKey != nil {
			t.Errorf("%s: error = %v, root key returned = %t, want %T and none", name, err, rootKey != nil, refused)
		}
	}
}

// TestOpen_AnotherLength opens wraps that are genuine but hold something other
// than a 32-byte key.
func TestOpen_AnotherLength(t *testing.T) {
	v := readVectors(t)[0]
	secret, wrap, binding := protect(t, unhex(t, v.Secret)), v.wrap(t), v.binding(t)
	for _, size := range []int{0, 16, 64} {
		if err := withKEK(secret, wrap, binding, func(header algparams.Header, kek []byte) error {
			aead, err := header.NewAEAD(kek)
			if err != nil {
				return err
			}
			wrap.Ciphertext = aead.Seal(nil, nil, make([]byte, size), binding.associatedData(wrap.Algorithms))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		_, err := Open(secret, wrap, binding)
		var refused *OpenError
		if !errors.As(err, &refused) {
			t.Errorf("a wrap of %d bytes: error = %v, want %T", size, err, refused)
		}
	}
}

// TestInputsRefused gives Seal and Open what no wrap is made or opened with.
func TestInputsRefused(t *testing.T) {
	v := readVectors(t)[0]
	header := unhex(t, v.Algorithms)
	short, err := algparams.Header{AEAD: algparams.AES256GCM, KDF: algparams.HKDFSHA256, KDFOutputLength: 16}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var input *InputError
	for name, try := range map[string]func() error{
		"a short secret": func() error {
			_, err := Open(randomKey(t, 16), v.wrap(t), v.binding(t))
			return err
		},
		"no secret": func() error {
			_, err := Open(nil, v.wrap(t), v.binding(t))
			return err
		},
		"a short root key": func() error {
			_, err := Seal(randomKey(t, 32), randomKey(t, 16), NewSalt(), header, v.binding(t))
			return err
		},
		"a short salt": func() error {
			_, err := Seal(randomKey(t, 32), randomKey(t, 32), NewSalt()[:16], header, v.binding(t))
			return err
		},
		"no barrier": func() error {
			_, err := Seal(randomKey(t, 32), randomKey(t, 32), NewSalt(), header, Binding{Node: v.Node, Entry: unhex(t, v.Entry)})
			return err
		},
		"a 128-bit wrapping key": func() error {
			_, err := Seal(randomKey(t, 32), randomKey(t, 32), NewSalt(), short, v.binding(t))
			return err
		},
		"bytes after the header": func() error {
			_, err := Seal(randomKey(t, 32), randomKey(t, 32), NewSalt(), append(bytes.Clone(header), 0), v.binding(t))
			return err
		},
	} {
		if err := try(); !errors.As(err, &input) {
			t.Errorf("%s: error = %v (%T), want %T", name, err, err, input)
		}
	}

	wrap := v.wrap(t)
	wrap.Algorithms = bytes.Replace(header, []byte("AES-256-GCM"), []byte("AES-256-XYZ"), 1)
	_, err = Open(protect(t, unhex(t, v.Secret)), wrap, v.binding(t))
	var unsupported *algparams.UnsupportedAlgorithmError
	if !errors.As(err, &unsupported) {
		t.Errorf("an unknown AEAD: error = %v (%T), want %T", err, err, unsupported)
	}
}

func TestNewSalt(t *testing.T) {
	if a, b := NewSalt(), NewSalt(); len(a) != 32 || bytes.Equal(a, b) {
		t.Errorf("two salts of %d bytes are equal = %t, want 32 random bytes each", len(a), bytes.Equal(a, b))
	}
}

// TestCeremony seals and opens a node's barrier with this package as the
// owner's client, for two entries.
func TestCeremony(t *testing.T) {
	ctx := context.Background()
	const barrier, node = "tenant/acme", "node-1"
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "sys/root"}, seal.NewDeferredSoftwareStrategy())
	if err != nil {
		t.Fatal(err)
	}
	s, err := b.BeginOwnerKeySeal(ctx, barrier, node, Supported())
	if err != nil {
		t.Fatalf("BeginOwnerKeySeal: %v", err)
	}
	defer s.Discard()
	rootKey, err := secure.CopyOut(s)
	if err != nil {
		t.Fatalf("copy the root key: %v", err)
	}
	held := protect(t, rootKey)
	// A recovery key is one secret for every salt.
	secrets := []*secure.Buffer{randomKey(t, 32), randomKey(t, 32)}
	bindings := []Binding{
		{Barrier: barrier, Node: node, Entry: bytes.Repeat([]byte{1}, 32)},
		{Barrier: barrier, Node: node, Entry: bytes.Repeat([]byte{2}, 32)},
	}
	var wraps []Wrap
	for i, secret := range secrets {
		wrap, err := Seal(secret, held, NewSalt(), s.Algorithms(), bindings[i])
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}
		wraps = append(wraps, wrap)
	}
	if err := s.Finish(ctx, wraps); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	for i, secret := range secrets {
		if err := b.Seal(); err != nil {
			t.Fatal(err)
		}
		opening, err := b.BeginOwnerKeyOpen(ctx, bindings[i].Entry, Supported())
		if err != nil {
			t.Fatalf("BeginOwnerKeyOpen: %v", err)
		}
		if _, err := Open(secrets[1-i], opening.Wrap, bindings[i]); err == nil {
			t.Fatal("the secret of the other entry opened the wrap")
		}
		rootKey, err := Open(secret, opening.Wrap, bindings[i])
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		next, err := Seal(secret, rootKey, NewSalt(), opening.NextAlgorithms, bindings[i])
		if err != nil {
			t.Fatalf("Seal: %v", err)
		}
		if err := b.FinishOwnerKeyOpen(ctx, rootKey, next); err != nil {
			t.Fatalf("FinishOwnerKeyOpen: %v", err)
		}
		if b.IsSealed() {
			t.Fatal("the barrier is still sealed")
		}
	}
}
