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

package user

// WithAuthMethodVocabulary sets the permitted-method vocabulary the store
// validates a policy against when one is written (CreateUser, UpdateUser):
// known reports whether a canonical method name is one this store's node can
// authenticate with. Without it, or with nil, the vocabulary is qrdb's
// built-in tokens (auth.IsBuiltinAuthMethod).
//
// Wire it from the node's OWN auth middleware (AuthMiddleware.IsAuthMethod,
// usually through a late-bound middleware.AuthMethodVocabulary, since the
// middleware is built after the store it enriches from). The vocabulary is
// per node on purpose: two nodes in one process have two authenticator
// chains, and a method one can authenticate must not become writable on the
// other.
//
// known is consulted at write time, never at construction, and never for a
// policy that is only being read or carried along unchanged.
func WithAuthMethodVocabulary(known func(method string) bool) Option {
	return func(s *kvUserStore) {
		s.knownMethod = known
	}
}
