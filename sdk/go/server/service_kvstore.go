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

package server

import "github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"

// NewServiceKVStore adapts a KVServicer, with its IndexServicer and
// TransactionServicer, to the KVStore a DAO runs over, so an embedder that
// holds the service layer (rather than raw storage) builds DAOs on it with
// secondary indexes. The transaction servicer is required: without it the
// constructor returns an error rather than a store that cannot guard writes.
//
// It lives here, not in the sdk/go root, because the adapter links the server
// lifecycle package; a caller of the root alone stays lean.
var NewServiceKVStore = lifecycle.NewGuardedKVStoreAdapter
