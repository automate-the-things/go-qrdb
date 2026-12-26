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

package server_test

import (
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

func TestNewServiceKVStore_RequiresTransactionService(t *testing.T) {
	var (
		kv  sdk.KVServicer
		idx sdk.ServiceIndexServicer
	)
	store, err := sdkserver.NewServiceKVStore(kv, idx, nil)
	if err == nil {
		t.Fatal("NewServiceKVStore without a transaction service succeeded, want an error")
	}
	var _ sdk.MultiGuardedBatchKVStore = store
	var _ sdk.KVStore = store
}
