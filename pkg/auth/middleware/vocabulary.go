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

package middleware

import "sync/atomic"

// AuthMethodVocabulary is a late-bound reference to ONE node's auth
// middleware vocabulary, for the node's user store.
//
// The order of construction forces the late binding: the user store is built
// first, because the middleware enriches identities from it, so the store
// cannot be handed the middleware itself. It is handed IsAuthMethod of this
// reference instead (user.WithAuthMethodVocabulary(v.IsAuthMethod)), and the
// node binds the middleware once it exists. The store consults it only when a
// policy is written, so the binding is in place for every write a caller can
// make.
//
// Until bound — and on a node with authentication disabled, which never binds
// — it answers for the built-in tokens only, failing closed on anything a
// chain would have contributed. The zero value is ready to use.
type AuthMethodVocabulary struct {
	mw atomic.Pointer[AuthMiddleware]
}

// Bind points the vocabulary at the node's middleware. A nil middleware
// leaves the built-in tokens as the vocabulary.
func (v *AuthMethodVocabulary) Bind(m *AuthMiddleware) {
	v.mw.Store(m)
}

// IsAuthMethod reports whether name is in the bound middleware's vocabulary,
// or is a built-in token when none is bound.
func (v *AuthMethodVocabulary) IsAuthMethod(name string) bool {
	return v.mw.Load().IsAuthMethod(name)
}
