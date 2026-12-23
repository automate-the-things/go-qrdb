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

package kvstore

import (
	"context"
	"errors"
)

// GuardedBatchProbeKey is the reserved key ProbeGuardedBatch guards on. The
// probe writes nothing, so the key is only ever read by the state machine's
// compare; it lives under ReservedPrefixSystem so no tenant can own it.
const GuardedBatchProbeKey = ReservedPrefixSystem + "capability_probe/guarded_batch"

// ProbeGuardedBatch reports whether s can actually honour
// PutAllIfAllUnchanged, rather than merely offering it by type.
//
// A guarded adapter over a transaction plane satisfies
// MultiGuardedBatchKVStore whenever the plane exists, but the state machine
// behind it decides at apply time whether it can evaluate a transaction at
// all. The probe asks it directly with a genuine no-op — one absent-guard and
// an empty write set, which changes nothing whether or not the guard holds —
// and classifies the answer three ways:
//
//   - nil error: capable (true, nil).
//   - an error matching ErrAtomicWriteUnsupported (GuardedBatchUnsupportedError
//     is how every guarded adapter reports a state machine without the
//     capability): definitively NOT capable (false, nil).
//   - any other error — no leader yet, a cancelled ctx, a transport failure —
//     is not evidence either way and is returned as-is (false, err). A caller
//     that caches the answer must not cache this one.
func ProbeGuardedBatch(ctx context.Context, s MultiGuardedBatchKVStore) (bool, error) {
	_, err := s.PutAllIfAllUnchanged(ctx, []Guard{{Key: GuardedBatchProbeKey}}, nil)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, ErrAtomicWriteUnsupported):
		return false, nil
	default:
		return false, err
	}
}
