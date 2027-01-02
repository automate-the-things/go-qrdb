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

// Package ownerkey makes and opens the wraps of an owner-key barrier on the
// owner's own device.
//
// Each serving node of such a barrier has a root key of its own and stores it
// only wrapped, once for each passkey or recovery key of the owner's list. The
// secret behind a wrap is 32 bytes: what a passkey yields for the wrap's salt,
// or the recovery key. It stays with the client; a node gets its own root key
// back and a new wrap, nothing else.
//
//	KEK  = HKDF(secret, salt, "go-qrdb/seal/owner-key/v1|" + barrier)
//	wrap = AEAD(KEK, root key, aad)
//	aad  = "go-qrdb/seal/owner-key/v1|" + header + barrier + node + entry
//
// Each of the four fields of aad is preceded by its length in bytes, 32 bits
// big-endian. The header names the algorithms (package algparams), and the
// AEAD puts its nonce in front of the ciphertext. testdata/vectors.json holds
// vectors that a client in another language is tested with. A vector with a
// "refused" field must not be made or opened, though its ciphertext is genuine:
// "format" marks a wrap that a node does not store either, and "entry" a wrap
// that names another entry ("wrap_entry") than the one it is opened for.
package ownerkey

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

const (
	label = "go-qrdb/seal/owner-key/v1|"

	keySize   = 32
	saltSize  = 32
	entrySize = 32
)

// Algorithms is what a client can compute. (Aliases
// pkg/seal.OwnerKeyAlgorithms.)
type Algorithms = seal.OwnerKeyAlgorithms

// Wrap is a root key wrapped for one entry. (Aliases pkg/seal.OwnerKeyWrap.)
type Wrap = seal.OwnerKeyWrap

// Binding is what a wrap is bound to. A client takes Barrier and Node from
// what it knows, not from the node that hands it a wrap, so that a wrap moved
// from another node or barrier does not open.
type Binding struct {
	// Barrier is the barrier's cluster-wide name, "tenant/<tenant>".
	Barrier string
	// Node is the ID of the node whose root key is wrapped.
	Node string
	// Entry is the entry's ID, 32 bytes: for a passkey the SHA-256 of its
	// credential ID.
	Entry []byte
}

// Supported returns the algorithms this package computes, which the client
// sends to a node when it begins a seal or an open.
func Supported() Algorithms {
	return Algorithms{AEAD: []string{algparams.AES256GCM}, KDF: []string{algparams.HKDFSHA256}}
}

// NewSalt returns the random salt of a new wrap. A passkey is evaluated with
// it to get the wrap's secret.
func NewSalt() []byte {
	salt := make([]byte, saltSize)
	// crypto/rand.Read never fails: it ends the program instead.
	_, _ = rand.Read(salt)
	return salt
}

// Seal wraps rootKey under secret and salt with the algorithms the node named.
// It reads secret and rootKey and leaves them to the caller; the wrap holds
// copies of salt, algorithms and the entry. Every wrap needs a salt of its own.
func Seal(secret, rootKey *secure.Buffer, salt, algorithms []byte, binding Binding) (Wrap, error) {
	if size := rootKey.Size(); size != keySize {
		return Wrap{}, &InputError{Reason: fmt.Sprintf("the root key has %d bytes, not %d", size, keySize)}
	}
	wrap := Wrap{Entry: bytes.Clone(binding.Entry), Algorithms: bytes.Clone(algorithms), Salt: bytes.Clone(salt)}
	err := withKEK(secret, wrap, binding, func(header algparams.Header, kek []byte) error {
		aead, err := header.NewAEAD(kek)
		if err != nil {
			return fmt.Errorf("ownerkey: seal the root key: %w", err)
		}
		return rootKey.WithBytes(func(key []byte) error {
			wrap.Ciphertext = aead.Seal(nil, nil, key, binding.associatedData(algorithms))
			return nil
		})
	})
	if err != nil {
		return Wrap{}, err
	}
	return wrap, nil
}

// Open recovers the root key from wrap in protected memory, which the caller
// destroys. It returns *OpenError when secret, or anything the wrap is bound
// to, is not what the wrap was made with, and when wrap names another entry
// than binding does.
func Open(secret *secure.Buffer, wrap Wrap, binding Binding) (*secure.Buffer, error) {
	rootKey, err := secure.NewBuffer(keySize)
	if err != nil {
		return nil, fmt.Errorf("ownerkey: protected memory for the root key: %w", err)
	}
	err = withKEK(secret, wrap, binding, func(header algparams.Header, kek []byte) error {
		if !bytes.Equal(wrap.Entry, binding.Entry) {
			return &OpenError{}
		}
		aead, err := header.NewAEAD(kek)
		if err != nil {
			return fmt.Errorf("ownerkey: open the wrap: %w", err)
		}
		// Any other length would make Open allocate outside dst.
		if len(wrap.Ciphertext) != keySize+aead.Overhead() {
			return &OpenError{}
		}
		return rootKey.WithBytes(func(dst []byte) error {
			if _, err := aead.Open(dst[:0], nil, wrap.Ciphertext, binding.associatedData(wrap.Algorithms)); err != nil {
				return &OpenError{}
			}
			return nil
		})
	})
	if err != nil {
		rootKey.Destroy()
		return nil, err
	}
	return rootKey, nil
}

// withKEK derives the key wrap is made under and calls fn with it. It refuses
// what a node refuses in a wrap (pkg/seal), but for the length of the
// ciphertext, which Open checks.
func withKEK(secret *secure.Buffer, wrap Wrap, binding Binding, fn func(algparams.Header, []byte) error) error {
	if size := secret.Size(); size != keySize {
		return &InputError{Reason: fmt.Sprintf("the secret has %d bytes, not %d", size, keySize)}
	}
	if len(wrap.Salt) != saltSize {
		return &InputError{Reason: fmt.Sprintf("the salt has %d bytes, not %d", len(wrap.Salt), saltSize)}
	}
	if binding.Barrier == "" || binding.Node == "" || len(binding.Entry) == 0 {
		return &InputError{Reason: "a wrap is bound to a barrier, a node and an entry, and one is empty"}
	}
	if len(binding.Entry) != entrySize {
		return &InputError{Reason: fmt.Sprintf("the entry has %d bytes, not %d", len(binding.Entry), entrySize)}
	}
	header, rest, err := algparams.Parse(wrap.Algorithms)
	if err != nil {
		return fmt.Errorf("ownerkey: read the wrap's algorithms: %w", err)
	}
	if len(rest) != 0 || header.AEAD == "" || header.KDF == "" || header.MAC != "" || header.KDFOutputLength != keySize {
		return &InputError{Reason: "the wrap's header does not name one derivation of a 256-bit key and one AEAD"}
	}
	var kek *secure.Buffer
	if err := secret.WithBytes(func(ikm []byte) error {
		derived, err := header.DeriveKey(ikm, wrap.Salt, label+binding.Barrier)
		if err != nil {
			return err
		}
		kek, err = secure.NewBufferFromBytes(derived)
		return err
	}); err != nil {
		return fmt.Errorf("ownerkey: derive the wrapping key: %w", err)
	}
	defer kek.Destroy()
	return kek.WithBytes(func(key []byte) error { return fn(header, key) })
}

// associatedData encodes what a wrap is bound to.
func (b Binding) associatedData(algorithms []byte) []byte {
	aad := []byte(label)
	for _, field := range [][]byte{algorithms, []byte(b.Barrier), []byte(b.Node), b.Entry} {
		aad = binary.BigEndian.AppendUint32(aad, uint32(len(field)))
		aad = append(aad, field...)
	}
	return aad
}

// OpenError is returned when a wrap does not open. It does not say which of
// the secret, the binding and the wrap is wrong: that cannot be told.
type OpenError struct{}

func (e *OpenError) Error() string {
	return "ownerkey: the wrap does not open with this key for this barrier, node and entry"
}

// InputError is returned for an input no wrap is made or opened with.
type InputError struct{ Reason string }

func (e *InputError) Error() string { return "ownerkey: " + e.Reason }
