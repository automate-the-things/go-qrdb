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
	Name string `json:"name"`
	// Refused is why no wrap is made or opened: "format" or "entry".
	Refused        string `json:"refused"`
	Secret         string `json:"secret"`
	Salt           string `json:"salt"`
	Barrier        string `json:"barrier"`
	Node           string `json:"node"`
	Entry          string `json:"entry"`
	WrapEntry      string `json:"wrap_entry"` // empty: Entry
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
	entry := v.Entry
	if v.WrapEntry != "" {
		entry = v.WrapEntry
	}
	return Wrap{
		Entry: unhex(t, entry), Algorithms: unhex(t, v.Algorithms),
		Salt: unhex(t, v.Salt), Ciphertext: unhex(t, v.Ciphertext),
	}
}

// readVectors returns the vectors that open.
func readVectors(t *testing.T) []vector {
	t.Helper()
	opening, _ := splitVectors(t)
	return opening
}

// splitVectors returns the vectors that open and those that are refused.
func splitVectors(t *testing.T) (opening, refused []vector) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "vectors.json"))
	if err != nil {
		t.Fatal(err)
	}
	var vectors []vector
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, v := range vectors {
		if v.Refused == "" {
			opening = append(opening, v)
		} else {
			refused = append(refused, v)
		}
	}
	if len(opening) == 0 || len(refused) == 0 {
		t.Fatalf("%d vectors that open and %d refused ones, want some of each", len(opening), len(refused))
	}
	return opening, refused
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

// TestVectors_Refused opens the shared vectors that no client opens, and makes
// wraps of the inputs of those whose format is refused. Their ciphertexts are
// genuine: only the check of the format or of the entry refuses them.
func TestVectors_Refused(t *testing.T) {
	_, vectors := splitVectors(t)
	for _, v := range vectors {
		t.Run(v.Name, func(t *testing.T) {
			wrap, binding := v.wrap(t), v.binding(t)
			secret := protect(t, unhex(t, v.Secret))
			rootKey, err := Open(secret, wrap, binding)
			if rootKey != nil {
				rootKey.Destroy()
				t.Error("Open returned a root key")
			}
			switch v.Refused {
			case "format":
				var input *InputError
				if !errors.As(err, &input) {
					t.Errorf("Open: error = %v, want %T", err, input)
				}
				made, err := Seal(secret, protect(t, unhex(t, v.RootKey)), wrap.Salt, wrap.Algorithms, binding)
				if !errors.As(err, &input) || made.Ciphertext != nil {
					t.Errorf("Seal: error = %v, wrap made = %t, want %T and none", err, made.Ciphertext != nil, input)
				}
			case "entry":
				var refused *OpenError
				if !errors.As(err, &refused) {
					t.Errorf("Open: error = %v, want %T", err, refused)
				}
			default:
				t.Errorf("unknown reason %q", v.Refused)
			}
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
		"another secret":       func(secret *[]byte, _ *Wrap, _ *Binding) { *secret = flip(*secret) },
		"another salt":         func(_ *[]byte, w *Wrap, _ *Binding) { w.Salt = flip(w.Salt) },
		"another barrier":      func(_ *[]byte, _ *Wrap, b *Binding) { b.Barrier = "tenant/other" },
		"another node":         func(_ *[]byte, _ *Wrap, b *Binding) { b.Node = "node-2" },
		"another entry":        func(_ *[]byte, _ *Wrap, b *Binding) { b.Entry = flip(b.Entry) },
		"a wrap's other entry": func(_ *[]byte, w *Wrap, _ *Binding) { w.Entry = flip(w.Entry) },
		"a wrap of no entry":   func(_ *[]byte, w *Wrap, _ *Binding) { w.Entry = nil },
		"another ciphertext":   func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = flip(w.Ciphertext) },
		"a cut ciphertext":     func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = w.Ciphertext[1:] },
		"no ciphertext":        func(_ *[]byte, w *Wrap, _ *Binding) { w.Ciphertext = nil },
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
	const (
		unbound   = "ownerkey: a wrap is bound to a barrier, a node and an entry, and one is empty"
		otherSize = "ownerkey: the wrap's header does not name one derivation of a 256-bit key and one AEAD"
	)
	entry := unhex(t, v.Entry)
	sealWith := func(secret, rootKey, salt int, algorithms []byte, b Binding) error {
		wrap, err := Seal(randomKey(t, secret), randomKey(t, rootKey), make([]byte, salt), algorithms, b)
		if wrap.Ciphertext != nil {
			t.Error("a refused Seal returned a ciphertext")
		}
		return err
	}
	open := func(secret *secure.Buffer, wrap Wrap, b Binding) error {
		rootKey, err := Open(secret, wrap, b)
		if rootKey != nil {
			t.Error("a refused Open returned a root key")
		}
		return err
	}
	saltless := v.wrap(t)
	saltless.Salt = nil
	destroyed := randomKey(t, 32)
	destroyed.Destroy()
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"open: a short secret", open(randomKey(t, 16), v.wrap(t), v.binding(t)), "ownerkey: the secret has 16 bytes, not 32"},
		{"open: no secret", open(nil, v.wrap(t), v.binding(t)), "ownerkey: the secret has 0 bytes, not 32"},
		{"open: a destroyed secret", open(destroyed, v.wrap(t), v.binding(t)), "ownerkey: the secret has 0 bytes, not 32"},
		{"open: no salt", open(randomKey(t, 32), saltless, v.binding(t)), "ownerkey: the salt has 0 bytes, not 32"},
		{"open: no node", open(randomKey(t, 32), v.wrap(t), Binding{Barrier: v.Barrier, Entry: entry}), unbound},
		{"seal: a short secret", sealWith(16, 32, 32, header, v.binding(t)), "ownerkey: the secret has 16 bytes, not 32"},
		{"seal: a short root key", sealWith(32, 16, 32, header, v.binding(t)), "ownerkey: the root key has 16 bytes, not 32"},
		{"seal: a short salt", sealWith(32, 32, 16, header, v.binding(t)), "ownerkey: the salt has 16 bytes, not 32"},
		{"seal: no barrier", sealWith(32, 32, 32, header, Binding{Node: v.Node, Entry: entry}), unbound},
		{"seal: no node", sealWith(32, 32, 32, header, Binding{Barrier: v.Barrier, Entry: entry}), unbound},
		{"seal: no entry", sealWith(32, 32, 32, header, Binding{Barrier: v.Barrier, Node: v.Node}), unbound},
		{"seal: a short entry", sealWith(32, 32, 32, header, Binding{Barrier: v.Barrier, Node: v.Node, Entry: entry[:31]}), "ownerkey: the entry has 31 bytes, not 32"},
		{"seal: a 128-bit wrapping key", sealWith(32, 32, 32, short, v.binding(t)), otherSize},
		{"seal: bytes after the header", sealWith(32, 32, 32, append(bytes.Clone(header), 0), v.binding(t)), otherSize},
	} {
		var input *InputError
		if !errors.As(tc.err, &input) {
			t.Errorf("%s: error = %v (%T), want %T", tc.name, tc.err, tc.err, input)
			continue
		}
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("%s: error = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestAlgorithmsRefused gives Seal and Open algorithm headers that name no
// complete, known set of algorithms.
func TestAlgorithmsRefused(t *testing.T) {
	v := readVectors(t)[0]
	noAEAD, err := algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: 32}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	unknown := bytes.Replace(unhex(t, v.Algorithms), []byte("AES-256-GCM"), []byte("AES-256-XYZ"), 1)
	secret := protect(t, unhex(t, v.Secret))
	for _, tc := range []struct {
		name       string
		algorithms []byte
		sealErr    string
		openErr    string
		as         func(error) bool
	}{
		{
			"no AEAD", noAEAD,
			"ownerkey: the wrap's header does not name one derivation of a 256-bit key and one AEAD",
			"ownerkey: the wrap's header does not name one derivation of a 256-bit key and one AEAD",
			func(err error) bool {
				var input *InputError
				return errors.As(err, &input)
			},
		},
		{
			"an unknown AEAD", unknown,
			`ownerkey: read the wrap's algorithms: algparams: unsupported AEAD "AES-256-XYZ"`,
			`ownerkey: read the wrap's algorithms: algparams: unsupported AEAD "AES-256-XYZ"`,
			isUnsupported,
		},
		{
			"no header", nil,
			"ownerkey: read the wrap's algorithms: algparams: the record does not start with a version 1 algorithm header",
			"ownerkey: read the wrap's algorithms: algparams: the record does not start with a version 1 algorithm header",
			func(err error) bool {
				var missing *algparams.MissingHeaderError
				return errors.As(err, &missing)
			},
		},
	} {
		made, err := Seal(secret, randomKey(t, 32), NewSalt(), tc.algorithms, v.binding(t))
		if !tc.as(err) || err.Error() != tc.sealErr || made.Ciphertext != nil {
			t.Errorf("Seal, %s: error = %v, wrap made = %t, want %q and none", tc.name, err, made.Ciphertext != nil, tc.sealErr)
		}
		wrap := v.wrap(t)
		wrap.Algorithms = tc.algorithms
		rootKey, err := Open(secret, wrap, v.binding(t))
		if !tc.as(err) || err.Error() != tc.openErr || rootKey != nil {
			t.Errorf("Open, %s: error = %v, root key returned = %t, want %q and none", tc.name, err, rootKey != nil, tc.openErr)
		}
	}
}

func isUnsupported(err error) bool {
	var unsupported *algparams.UnsupportedAlgorithmError
	return errors.As(err, &unsupported)
}

// TestOpen_RefusalNamesNoCause reads the text of a refused open: it is the
// same for a wrong secret and for a wrong node.
func TestOpen_RefusalNamesNoCause(t *testing.T) {
	v := readVectors(t)[0]
	const want = "ownerkey: the wrap does not open with this key for this barrier, node and entry"
	moved := v.binding(t)
	moved.Node = "node-2"
	_, wrongSecret := Open(randomKey(t, 32), v.wrap(t), v.binding(t))
	_, wrongNode := Open(protect(t, unhex(t, v.Secret)), v.wrap(t), moved)
	for name, err := range map[string]error{"another secret": wrongSecret, "another node": wrongNode} {
		if err == nil || err.Error() != want {
			t.Errorf("%s: error = %v, want %q", name, err, want)
		}
	}
}

func TestNewSalt(t *testing.T) {
	if a, b := NewSalt(), NewSalt(); len(a) != 32 || bytes.Equal(a, b) {
		t.Errorf("two salts of %d bytes are equal = %t, want 32 random bytes each", len(a), bytes.Equal(a, b))
	}
}

// TestSeal_WrapKeepsItsOwnBytes uses the buffers of one wrap again for the
// next.
func TestSeal_WrapKeepsItsOwnBytes(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	secret, rootKey := randomKey(t, 32), protect(t, bytes.Clone(key))
	salt := NewSalt()
	algorithms := unhex(t, readVectors(t)[0].Algorithms)
	entry := bytes.Repeat([]byte{1}, 32)
	bind := func(entry []byte) Binding { return Binding{Barrier: "tenant/acme", Node: "node-1", Entry: entry} }

	wrap, err := Seal(secret, rootKey, salt, algorithms, bind(entry))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for name, field := range map[string]struct{ wrap, buffer []byte }{
		"salt": {wrap.Salt, salt}, "algorithms": {wrap.Algorithms, algorithms}, "entry": {wrap.Entry, entry},
	} {
		before := bytes.Clone(field.buffer)
		for i := range field.buffer {
			field.buffer[i] ^= 0xff
		}
		if !bytes.Equal(field.wrap, before) {
			t.Errorf("the wrap's %s changed with the caller's buffer", name)
		}
	}
	got, err := Open(secret, wrap, bind(bytes.Repeat([]byte{1}, 32)))
	if err != nil {
		t.Fatalf("Open after the buffers were used again: %v", err)
	}
	wantKey(t, got, key)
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
		if err := b.FinishOwnerKeyOpen(ctx, rootKey, opening.Wrap, next); err != nil {
			t.Fatalf("FinishOwnerKeyOpen: %v", err)
		}
		if b.IsSealed() {
			t.Fatal("the barrier is still sealed")
		}
	}
}
