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

//go:build qrdb_vlog

package vlog

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/sha256"
)

// SoftwareHeadSignerProvider is the HeadSignerProvider go-qrdb ships: it signs
// with the log's own k/<version> key record, which never leaves the server.
type SoftwareHeadSignerProvider struct {
	keys SigningKeyReader
}

var _ HeadSignerProvider = (*SoftwareHeadSignerProvider)(nil)

// NewSoftwareHeadSignerProvider returns the provider reading keys from keys.
func NewSoftwareHeadSignerProvider(keys SigningKeyReader) *SoftwareHeadSignerProvider {
	return &SoftwareHeadSignerProvider{keys: keys}
}

// CreateKey generates a key of req.Type at req.Version from crypto/rand and
// returns it with its k/<version> record, which the log stores in the same
// proposal that records the key. The key is never written anywhere else.
func (p *SoftwareHeadSignerProvider) CreateKey(ctx context.Context, req CreateKeyRequest) (CreatedKey, error) {
	if err := ctx.Err(); err != nil {
		return CreatedKey{}, err
	}
	k, err := GenerateSigningKey(req.Type, req.Version)
	if err != nil {
		return CreatedKey{}, err
	}
	// GenerateSigningKey encodes only a key Signer decodes.
	signer, _, _ := k.Signer()
	return CreatedKey{Ref: KeyRef(k.Version), Public: signer.Public(), Record: &k}, nil
}

// HeadSigner reads the key req.KeyRef names and returns a signer over it.
func (p *SoftwareHeadSignerProvider) HeadSigner(ctx context.Context, req HeadSignerRequest) (HeadSigner, error) {
	version, err := ParseKeyRef(req.KeyRef)
	if err != nil {
		return nil, err
	}
	if version != req.KeyVersion {
		return nil, &InvalidSigningKeyError{Reason: "key reference " + req.KeyRef + " for key version " + KeyRef(req.KeyVersion)}
	}
	id := LogID{TenantID: req.TenantID, Database: req.Database, Log: req.Log}
	k, err := p.keys.ReadSigningKey(ctx, id, version)
	if err != nil {
		return nil, err
	}
	return NewSoftwareHeadSigner(id.String(), *k)
}

// softwareSigner is a HeadSigner over an in-memory key.
type softwareSigner struct {
	name    string
	version uint32
	typ     SignatureType
	key     crypto.Signer
	hash    uint32
}

var _ HeadSigner = (*softwareSigner)(nil)

// NewSoftwareHeadSigner returns a HeadSigner named name over k.
func NewSoftwareHeadSigner(name string, k SigningKey) (HeadSigner, error) {
	key, t, err := k.Signer()
	if err != nil {
		return nil, err
	}
	keyHash := KeyHash
	if t == signatureMLDSA44 {
		keyHash = CosignatureKeyHash
	}
	hash, err := keyHash(name, key.Public())
	if err != nil {
		return nil, err
	}
	return &softwareSigner{name: name, version: k.Version, typ: t, key: key, hash: hash}, nil
}

func (s *softwareSigner) Name() string                 { return s.name }
func (s *softwareSigner) KeyHash() uint32              { return s.hash }
func (s *softwareSigner) KeyVersion() uint32           { return s.version }
func (s *softwareSigner) SignatureType() SignatureType { return s.typ }
func (s *softwareSigner) Public() crypto.PublicKey     { return s.key.Public() }

// Sign signs msg: Ed25519 and ML-DSA-44 over the message itself, ECDSA over its
// SHA-256.
func (s *softwareSigner) Sign(ctx context.Context, msg []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.typ == SignatureEd25519 || s.typ == signatureMLDSA44 {
		return s.key.Sign(nil, msg, crypto.Hash(0))
	}
	digest := sha256.Sum256(msg)
	return s.key.Sign(rand.Reader, digest[:], crypto.SHA256)
}
