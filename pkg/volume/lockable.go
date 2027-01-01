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

package volume

import (
	"context"
	"encoding/binary"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// volumeInfoLabel domain-separates this package's HKDF info string from
// every other deriver that reads the same root key (per-tenant DEKs, auth
// factor decoys). It is a fixed label, not a credential.
//
// #nosec G101 -- domain-separation label, not a credential.
const volumeInfoLabel = "qrdb/volume/v2"

// volumeKeyLen is the derived key length in bytes (AES-256).
const volumeKeyLen = 32

// Lockable is implemented by a Volume whose provider can lock and unlock the
// underlying device in step with the node's system barrier (decision D6,
// ruled 2026-10-04: docs/volume-pools/architecture.md#decisions-ruled-2026-10-04).
// The "dir" provider does not implement it; a sealed node has nothing to
// unlock for a plain directory.
//
// A Lockable's Unlock/Lock are called by the composing layer (pkg/seal's
// VolumeLifecycle), never by the Provider itself, and never concurrently
// with each other for the same Volume.
type Lockable interface {
	// Unlock makes the volume's data readable, given the per-volume key the
	// caller derived from the node's now-unsealed system barrier with
	// DeriveVolumeKey. Unlock of an already-unlocked volume returns nil.
	// The caller wipes key immediately after this call returns, so an
	// implementation that needs the key beyond the call must copy it.
	//
	// A key that does not open the volume is an error. An implementation
	// never creates or formats the volume in answer to it: the volume may
	// hold data encrypted under another key.
	Unlock(ctx context.Context, key VolumeKey) error
	// Lock makes the volume's data unreadable again. Lock of an
	// already-locked volume returns nil. Lock takes no key: it is the
	// inverse of mapping the device available, not of decrypting it.
	Lock(ctx context.Context) error
}

// LockableProvider is an optional Provider interface: a provider states
// whether the volumes it opens implement Lockable, without opening one.
// Catalog.AdmitMove reads it for decision Q9 (a Lockable-to-non-Lockable
// move is refused). A provider that does not
// implement it fails closed: it counts as Lockable when it is the move's
// source and as not Lockable when it is the destination.
type LockableProvider interface {
	OpensLockable() bool
}

// VolumeKey is a per-volume, per-node symmetric key used by a Lockable's
// Unlock. It is derived fresh by DeriveVolumeKey at every system-barrier
// unseal and is never persisted anywhere: a sealed node's system barrier has
// no root key to derive it from, so a sealed node cannot unlock its
// volumes. The caller wipes it with Wipe immediately after the Unlock call
// returns.
type VolumeKey [volumeKeyLen]byte

// Wipe zeroes the key in place. Safe to call more than once.
func (k *VolumeKey) Wipe() {
	secure.Wipe(k[:])
}

// DeriveVolumeKey derives the symmetric key for the volume identified by
// nodeID and pool, from the system barrier's unwrapped root key, with the KDF
// header names.
//
// The info string binds the header's bytes, and nodeID and pool each with its
// length: a changed header
// derives another key, no two (node, pool) pairs ever derive the same key, and
// a node never derives another node's key for the same pool. Under decision
// D1's one-volume-per-pool-per-node granularity, (node, pool) already
// identifies the volume; a future per-tenant extension of this hook would add
// a further, tenant-id component to the info string rather than changing this
// function's contract.
//
// header must name a KDF that derives exactly the 32 bytes of a VolumeKey, and
// nothing else: a volume's key is all this construction makes. Any other
// header is refused with *VolumeKeyDerivationError. The caller keeps the
// header, authenticated, for as long as the volume exists; it is not a secret.
//
// masterKey must be the system barrier's unwrapped root key (StorageBarrier
// .GetMasterKey()); it is never retained by this function. The key this
// function returns is never persisted: callers re-derive it at every unseal
// and wipe it after use.
func DeriveVolumeKey(masterKey []byte, header algparams.Header, nodeID, pool string) (VolumeKey, error) {
	var key VolumeKey
	if len(masterKey) == 0 {
		return key, &InvalidMasterKeyError{}
	}
	if nodeID == "" || pool == "" {
		return key, &InvalidVolumeIdentityError{NodeID: nodeID, Pool: pool}
	}
	derived, err := deriveVolumeKeyBytes(masterKey, header, nodeID, pool)
	if err != nil {
		return key, &VolumeKeyDerivationError{NodeID: nodeID, Pool: pool, Err: err}
	}
	copy(key[:], derived)
	secure.Wipe(derived)
	return key, nil
}

// deriveVolumeKeyBytes refuses a header that does not describe a volume key
// and derives the key's bytes under one that does.
func deriveVolumeKeyBytes(masterKey []byte, header algparams.Header, nodeID, pool string) ([]byte, error) {
	// The header's own checks come first, so that an algorithm this build does
	// not have is reported as that.
	bound, err := header.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if header.AEAD != "" || header.MAC != "" {
		return nil, &algparams.MalformedHeaderError{Reason: "a volume key has a KDF only"}
	}
	if header.KDFOutputLength != volumeKeyLen {
		return nil, &algparams.MalformedHeaderError{
			Reason: "it derives " + strconv.FormatUint(uint64(header.KDFOutputLength), 10) +
				" bytes, a volume key has " + strconv.Itoa(volumeKeyLen),
		}
	}
	info := append([]byte(volumeInfoLabel+"\x00"), bound...)
	// The header says itself where it ends. The names may hold any byte, so
	// each has its length before it: two pairs never give the same info.
	for _, name := range []string{nodeID, pool} {
		info = binary.BigEndian.AppendUint64(info, uint64(len(name)))
		info = append(info, name...)
	}
	return header.DeriveKey(masterKey, nil, string(info))
}
