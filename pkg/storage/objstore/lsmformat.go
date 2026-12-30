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

package objstore

import (
	"context"
	"io"
	"strings"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
)

// lsmFormatVersion is the object layout of a store whose objects are the
// SSTables of Pebble databases (object-storage-lsm). The flat encoded-name
// layout is formatVersion; neither opens the other's store.
const lsmFormatVersion = "3"

// EnsureLSMFormat refuses a store that was not written by the LSM layout and
// marks an empty one as that layout (object-storage-lsm OS-5 A: refuse at
// open, no migration). Call it once on a store before the first NewRemote
// on it.
//
// The marker is the object formatMarkerName at the store root, the one the
// flat layout checks: a store marked "3" opens; any other value (the flat
// layout writes "2") is a *FormatVersionMismatchError; a non-empty store
// without a marker is a *LSMFormatMarkerMissingError. The marker sits
// outside every Remote prefix, so Remote.List never returns it.
func EnsureLSMFormat(ctx context.Context, store objcommon.Storage) error {
	if store == nil {
		return &InvalidRemoteError{Reason: "nil store"}
	}
	rc, err := store.GetWithContext(ctx, formatMarkerName)
	if err == nil {
		defer func() { _ = rc.Close() }()
		found, readErr := io.ReadAll(rc)
		if readErr != nil {
			return readErr
		}
		if string(found) != lsmFormatVersion {
			return &FormatVersionMismatchError{Found: string(found), Want: lsmFormatVersion}
		}
		return nil
	}
	if !missingIn(ctx, store, formatMarkerName, err) {
		return err
	}
	names, err := store.ListWithContext(ctx, "")
	if err != nil {
		return err
	}
	if len(names) > 0 {
		return &LSMFormatMarkerMissingError{}
	}
	return store.PutWithContext(ctx, formatMarkerName, strings.NewReader(lsmFormatVersion))
}
