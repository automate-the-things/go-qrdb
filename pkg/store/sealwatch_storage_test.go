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

package store

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	filestore "github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// TestBarrierSealed_StorageRefusals: the storage packages' sealed refusals,
// which cannot carry pkg/seal's sentinels, are sealed refusals too.
func TestBarrierSealed_StorageRefusals(t *testing.T) {
	for _, err := range []error{
		quiesce.ErrSealing,
		&filestore.SealedError{Err: quiesce.ErrSealing},
		&pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed},
		&WriteError{Err: &filestore.SealedError{Err: quiesce.ErrSealing}},
		&WriteError{Err: &pebblestore.SealedError{Err: pebblestore.ErrBarrierSealed}},
	} {
		if !barrierSealed(err) {
			t.Errorf("barrierSealed(%v) = false; want true", err)
		}
	}
}
