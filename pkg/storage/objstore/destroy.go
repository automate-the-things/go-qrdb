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
	"errors"
	"strings"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
)

// DeletePrefix deletes every object a Remote over the same store and prefix
// holds: every object named under "<prefix>/". Objects under any other
// prefix, including one that merely starts with the same characters, are
// left alone. It refuses the prefixes NewRemote refuses, an empty one first,
// so it can never empty a whole bucket.
//
// It is idempotent: a prefix with no objects, or an object another caller
// deleted between the list and the delete, is success. It stops at the first
// list or delete error and returns it with the count deleted so far; a retry
// resumes where it stopped.
func DeletePrefix(ctx context.Context, store objcommon.Storage, prefix string) (int, error) {
	switch {
	case store == nil:
		return 0, &InvalidRemoteError{Prefix: prefix, Reason: "nil store"}
	case prefix == "":
		return 0, &InvalidRemoteError{Prefix: prefix, Reason: "empty prefix"}
	case strings.HasPrefix(prefix, "/"):
		return 0, &InvalidRemoteError{Prefix: prefix, Reason: "prefix has a leading /"}
	case strings.ContainsRune(prefix, 0):
		return 0, &InvalidRemoteError{Prefix: prefix, Reason: "prefix contains a NUL"}
	}
	base := prefix + "/"
	keys, err := store.ListWithContext(ctx, base)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for _, k := range keys {
		// A provider with a looser prefix match may list keys outside base.
		if !strings.HasPrefix(k, base) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return deleted, err
		}
		if err := mapNotExist(store.DeleteWithContext(ctx, k)); err != nil {
			if errors.Is(err, objcommon.ErrKeyNotFound) {
				continue
			}
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}
