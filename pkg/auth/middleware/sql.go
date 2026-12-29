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

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// Authenticate runs the authenticator chain and returns an enriched
// identity for use by SQL protocol servers. This is the exported version
// of the internal authenticate method.
func (m *AuthMiddleware) Authenticate(ctx context.Context) (context.Context, *auth.Identity, error) {
	return m.authenticate(ctx)
}
