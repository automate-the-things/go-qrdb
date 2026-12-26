// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
