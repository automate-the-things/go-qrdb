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

package statemachine

import (
	"bytes"
	"encoding/binary"

	"github.com/jeremyhahn/go-qrdb/pkg/statedigest"
)

// stateDigest answers a statedigest.Query: the SHA-256 state digest of every
// replicated record, with the applied index read from the same view.
//
// The batch lock is taken exclusively, so no apply batch is in flight while
// the records are visited and the applied-index marker read with them names
// exactly the index the records reflect.
func (k *KVStateMachine) stateDigest() (statedigest.Digest, error) {
	k.batch.Lock()
	defer k.batch.Unlock()

	b := statedigest.NewBuilder()
	applied, err := k.visitState(b.Add)
	if err != nil {
		return statedigest.Digest{}, err
	}
	return b.Finish(applied), nil
}

// visitState calls fn for every replicated record in ascending key order and
// returns the applied index recorded beside them; absent, it is zero. The
// applied-index marker is reported, not visited: it is the one record whose
// value is the index rather than state. The caller holds the batch lock
// exclusively.
func (k *KVStateMachine) visitState(fn RecordVisitor) (uint64, error) {
	marker := []byte(diskMetaKeyLastApplied)
	var applied uint64
	err := k.backend.Records(func(key, value []byte) error {
		if !bytes.Equal(key, marker) {
			return fn(key, value)
		}
		if len(value) != 8 {
			return &IncompleteDataError{Reason: "last-applied marker has invalid length"}
		}
		applied = binary.BigEndian.Uint64(value)
		return nil
	})
	return applied, err
}
