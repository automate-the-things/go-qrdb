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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// volumeKeyRecordSuffix names the volume key records beside the root key. Like
// every sibling of the root key it starts with a "." and not with a "/": in a
// file backend the root key is a file and has no children.
const volumeKeyRecordSuffix = ".volume-key."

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
// derived with when the barrier selects no other KDF.
func defaultVolumeKeyHeader() algparams.Header {
	return algparams.Header{
		KDF:             algparams.HKDFSHA256,
		KDFOutputLength: uint32(len(volume.VolumeKey{})),
	}
}

// volumeKeyHeader returns the algorithm header the volume key of pool on
// nodeID is derived with, from the record beside the root key. At the pool's
// first unlock there is no record: it is written then, with the selected KDF
// or the default one, and read back before any key is derived, so no volume is ever
// encrypted under a key whose header is not stored.
//
// The record is the header followed by nodeID and pool, sealed by the barrier.
// The seal makes a changed record unreadable, and the names make a record
// copied from another node or pool one that is refused. A record that cannot
// be read is an error and is never replaced: another header derives another
// key, which does not open the volume.
func (b *StorageBarrier) volumeKeyHeader(ctx context.Context, nodeID, pool string) (algparams.Header, error) {
	header, err := b.readOrCreateVolumeKeyRecord(ctx, nodeID, pool)
	if err != nil {
		return algparams.Header{}, &volumeKeyRecordError{Pool: pool, Err: err}
	}
	return header, nil
}

func (b *StorageBarrier) readOrCreateVolumeKeyRecord(ctx context.Context, nodeID, pool string) (algparams.Header, error) {
	identity := nodeID + "\x00" + pool
	path := b.volumeKeyRecordPath(identity)
	exists, err := b.base.Exists(ctx, path)
	if err != nil {
		return algparams.Header{}, err
	}
	if !exists {
		selected := defaultVolumeKeyHeader()
		selected.KDF = cmp.Or(b.algorithms.KDF, selected.KDF)
		record, err := selected.MarshalBinary()
		if err != nil {
			return algparams.Header{}, err
		}
		// Whether this call or a concurrent one stored the record does not
		// matter: the stored one is read below.
		if _, err := b.PutIfAbsent(ctx, path, append(record, identity...)); err != nil {
			return algparams.Header{}, err
		}
	}
	record, err := b.Get(ctx, path)
	if err != nil {
		return algparams.Header{}, err
	}
	header, bound, err := algparams.Parse(record)
	if err != nil {
		return algparams.Header{}, err
	}
	if string(bound) != identity {
		return algparams.Header{}, errVolumeKeyRecordIdentity
	}
	return header, nil
}

// volumeKeyRecordPath returns where the record for identity is stored. A pool
// name may hold any character and have any length, so the path carries a
// digest of the names; the record itself carries them in full.
func (b *StorageBarrier) volumeKeyRecordPath(identity string) string {
	digest := sha256.Sum256([]byte(identity))
	return b.config.RootKeyPath + volumeKeyRecordSuffix + hex.EncodeToString(digest[:])
}

// deleteVolumeKeyRecords removes every volume key record beside the root key.
// They are sealed under that key, so without it nobody can read them, and one
// left behind would be refused at the first unlock under the next root key.
func (b *StorageBarrier) deleteVolumeKeyRecords(ctx context.Context) error {
	paths, err := b.base.List(ctx, b.config.RootKeyPath+volumeKeyRecordSuffix)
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
