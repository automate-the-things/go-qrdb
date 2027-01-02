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

package seal

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// volumeKeyRecordSuffix names the volume key records beside the root key. Like
// every sibling of the root key it starts with a "." and not with a "/": in a
// file backend the root key is a file and has no children.
const volumeKeyRecordSuffix = ".volume-key."

// volumeKeyRecordMarkerSuffix names, beside the root key, the marker that a
// pool's volume key record has been written. Its path ends like the record's.
const volumeKeyRecordMarkerSuffix = ".volume-key-recorded."

// errVolumeKeyRecordMissing is the cause of a volumeKeyRecordError for a pool
// that had a record and has none now.
var errVolumeKeyRecordMissing = errors.New("the pool had a record and it is missing: restore it from a backup")

// errVolumeKeyRecordIdentity is the cause of a volumeKeyRecordError for a
// record that opens but was written for another node or pool.
var errVolumeKeyRecordIdentity = errors.New("the record belongs to another node or pool")

// volumeKeyRecordError reports that the record of a pool's algorithm header
// could not be written, or was refused when it was read.
type volumeKeyRecordError struct {
	Pool string
	Err  error
}

// Error implements the error interface.
func (e *volumeKeyRecordError) Error() string {
	return "qrdb/seal: volume key record of pool " + strconv.Quote(e.Pool) + ": " + e.Err.Error()
}

// Unwrap supports errors.Is / errors.As against the cause.
func (e *volumeKeyRecordError) Unwrap() error { return e.Err }

// defaultVolumeKeyHeader names the algorithms a new pool's volume key is
// derived with.
func defaultVolumeKeyHeader() algparams.Header {
	return algparams.Header{
		KDF:             algparams.HKDFSHA256,
		KDFOutputLength: uint32(len(volume.VolumeKey{})),
	}
}

// volumeKeyHeader returns the algorithm header the volume key of pool on
// nodeID is derived with, from the record beside the root key. At the pool's
// first unlock there is no record: it is written then, with the default
// header, and read back before any key is derived, so no volume is ever
// encrypted under a key whose header is not stored.
//
// A marker that the record has been written is stored after it and before any
// key is derived. A pool with a marker and no record has lost the record: that
// is an error, and no new one is written, since nobody knows which header the
// lost one named. A pool without either is at its first unlock as far as the
// store tells; a pool of an earlier release, or one that lost both, looks the
// same.
//
// The record is the header followed by the identity of nodeID and pool
// (volumeKeyRecordIdentity), sealed by the barrier.
// The seal makes a changed record unreadable, and the names make a record
// copied from another node or pool one that is refused. A record that cannot
// be read is an error and is never replaced: another header derives another
// key, which does not open the volume.
//
// created reports that this call wrote the record, also when it then fails.
func (b *StorageBarrier) volumeKeyHeader(ctx context.Context, nodeID, pool string) (header algparams.Header, created bool, err error) {
	header, created, err = b.readOrCreateVolumeKeyRecord(ctx, nodeID, pool)
	if err != nil {
		return algparams.Header{}, created, &volumeKeyRecordError{Pool: pool, Err: err}
	}
	return header, created, nil
}

func (b *StorageBarrier) readOrCreateVolumeKeyRecord(ctx context.Context, nodeID, pool string) (header algparams.Header, created bool, err error) {
	identity := volumeKeyRecordIdentity(nodeID, pool)
	path, marker := b.volumeKeyRecordPath(identity), b.volumeKeyRecordMarkerPath(identity)
	// The marker is looked for first: it is stored after the record, so a
	// concurrent first unlock that has stored it has stored the record too.
	marked, err := b.base.Exists(ctx, marker)
	if err != nil {
		return algparams.Header{}, false, err
	}
	if !marked {
		created, err = b.createVolumeKeyRecord(ctx, path, identity)
		if err != nil {
			return algparams.Header{}, created, err
		}
		if _, err := b.PutIfAbsent(ctx, marker, []byte(identity)); err != nil {
			return algparams.Header{}, created, err
		}
	}
	record, err := b.Get(ctx, path)
	if isSecretNotFound(err) {
		return algparams.Header{}, created, errVolumeKeyRecordMissing
	}
	if err != nil {
		return algparams.Header{}, created, err
	}
	header, bound, err := algparams.Parse(record)
	if err != nil {
		return algparams.Header{}, created, err
	}
	if string(bound) != identity {
		return algparams.Header{}, created, errVolumeKeyRecordIdentity
	}
	return header, created, nil
}

// createVolumeKeyRecord stores the record for identity at path, with the
// default header, unless there is one. Whether this call or a concurrent one
// stored it does not matter for the key: the caller reads the stored one.
func (b *StorageBarrier) createVolumeKeyRecord(ctx context.Context, path, identity string) (created bool, err error) {
	exists, err := b.base.Exists(ctx, path)
	if err != nil || exists {
		return false, err
	}
	record, err := defaultVolumeKeyHeader().MarshalBinary()
	if err != nil {
		return false, err
	}
	return b.PutIfAbsent(ctx, path, append(record, identity...))
}

// volumeKeyRecordIdentity returns nodeID and pool as one string, each with its
// length (8 bytes, big-endian) before it. Either name may hold any byte, and no
// two pairs give the same identity.
func volumeKeyRecordIdentity(nodeID, pool string) string {
	var out []byte
	for _, name := range []string{nodeID, pool} {
		out = binary.BigEndian.AppendUint64(out, uint64(len(name)))
		out = append(out, name...)
	}
	return string(out)
}

// volumeKeyRecordPath returns where the record for identity is stored. A pool
// name may hold any character and have any length, so the path carries a
// digest of the names; the record itself carries them in full.
func (b *StorageBarrier) volumeKeyRecordPath(identity string) string {
	return b.config.RootKeyPath + volumeKeyRecordSuffix + volumeKeyRecordDigest(identity)
}

// volumeKeyRecordMarkerPath returns where the marker that the record for
// identity has been written is stored.
func (b *StorageBarrier) volumeKeyRecordMarkerPath(identity string) string {
	return b.config.RootKeyPath + volumeKeyRecordMarkerSuffix + volumeKeyRecordDigest(identity)
}

// volumeKeyRecordDigest returns the digest that stands for identity in a path.
func volumeKeyRecordDigest(identity string) string {
	digest := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(digest[:])
}

// isVolumeKeyRecordName reports whether name, the end of a path after one of
// the two suffixes, is what volumeKeyRecordDigest gives: a whole digest in
// lower case hex, with nothing after it.
func isVolumeKeyRecordName(name string) bool {
	digest, err := hex.DecodeString(name)
	return err == nil && len(digest) == sha256.Size && hex.EncodeToString(digest) == name
}

// ownVolumeKeyRecords lists the volume key records stored beside the root key,
// and the markers that they have been written.
// Any other key under the same prefixes is left out: a root key path is free
// text, so another barrier of the same store may have its root key there.
func (b *StorageBarrier) ownVolumeKeyRecords(ctx context.Context) ([]string, error) {
	var own []string
	for _, suffix := range []string{volumeKeyRecordSuffix, volumeKeyRecordMarkerSuffix} {
		prefix := b.config.RootKeyPath + suffix
		paths, err := b.base.List(ctx, prefix)
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			if name, ok := strings.CutPrefix(path, prefix); ok && isVolumeKeyRecordName(name) {
				own = append(own, path)
			}
		}
	}
	return own, nil
}

// deleteVolumeKeyRecords removes every volume key record beside the root key,
// and its marker. The records are sealed under that key, so without it nobody can read them, and one
// left behind would be refused at the first unlock under the next root key.
func (b *StorageBarrier) deleteVolumeKeyRecords(ctx context.Context) error {
	paths, err := b.ownVolumeKeyRecords(ctx)
	if err != nil {
		return err
	}
	for _, path := range paths {
		if err := b.base.Delete(ctx, path); err != nil && !isSecretNotFound(err) {
			return err
		}
	}
	return nil
}

// clearLeftoverVolumeKeyRecords removes, before a root key is created, the
// volume key records and markers an earlier root key at the same path left behind: a
// deletion of that root key stopped before it reached them. It must run to the
// end before the new root key is stored, so no root key is ever in force beside
// a record it cannot read, wherever either of the two stops.
//
// Another initializer may store its root key, and records under it, at any
// point. So the records are read before the root key is looked for, and each is
// deleted only while it still holds what was read: a record that was there
// while no root key was is nobody's.
func (b *StorageBarrier) clearLeftoverVolumeKeyRecords(ctx context.Context) error {
	paths, err := b.ownVolumeKeyRecords(ctx)
	if err != nil || len(paths) == 0 {
		return err
	}
	leftover := make(map[string][]byte, len(paths))
	for _, path := range paths {
		stored, err := b.base.Get(ctx, path)
		if err != nil && !isSecretNotFound(err) {
			return err
		}
		if err == nil && stored != nil {
			leftover[path] = stored
		}
	}
	initialized, err := b.base.Exists(ctx, b.config.RootKeyPath)
	if err != nil {
		return err
	}
	if initialized {
		return ErrAlreadyInitialized
	}
	for path, stored := range leftover {
		if _, err := b.base.CompareAndDelete(ctx, path, stored); err != nil && !isSecretNotFound(err) {
			return err
		}
	}
	return nil
}
