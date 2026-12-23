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

import "github.com/jeremyhahn/go-qrdb/pkg/service"

// newNamespacedKVService is a test fixture: a namespacedKVService that
// prefixes all keys with "{namespace}/" and carries no database guard. The
// server builds its views as literals (see rest_registry.go and
// namespaced_mvcc.go), so this lives beside the tests that use it.
func newNamespacedKVService(inner service.KVServicer, namespace string) *namespacedKVService {
	return &namespacedKVService{
		inner:  inner,
		prefix: namespace + "/",
	}
}
