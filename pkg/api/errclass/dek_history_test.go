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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// A destroy refused because the store cannot remove the record's earlier
// revisions is a missing capability; one refused until every member of the
// cluster can is worth a retry. Both reach a transport inside a
// *dek.StoreError.
func TestClassify_DestroyKeyHistoryRefusals(t *testing.T) {
	for want, cause := range map[Class]error{
		Unimplemented: kvstore.ErrHistoryEraseUnsupported,
		Unavailable:   &feature.NotActiveError{Feature: "key-history-erase", ShardID: 1},
	} {
		err := &dek.StoreError{TenantID: "acme", Op: "write", Err: cause}
		if got := Classify(err); got != want {
			t.Errorf("Classify(%v) = %v, want %v", err, got, want)
		}
	}
}
