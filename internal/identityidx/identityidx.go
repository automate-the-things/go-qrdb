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

// Package identityidx holds the keyspace of the cross-tenant identity index
// (go-qrdb#1787) for the packages inside this module that route or inspect
// its keys: the tenant package that owns the index, the built-in role seeder
// that sends index keys to the system tenant's namespace, and their tests.
// Being internal, the keyspace is not part of the tenant package's public
// API.
package identityidx

import "github.com/jeremyhahn/go-qrdb/pkg/kvstore"

// Keyspace is the prefix every key of the identity index lives under: the
// claims, the per-tenant entries, the teardown fences and the release
// markers. A store that keeps a tenant's records in the tenant's namespace
// and the index in the system tenant's (the built-in role seeder) routes on
// it.
const Keyspace = kvstore.ReservedPrefixSystem + "identity_idx/"
