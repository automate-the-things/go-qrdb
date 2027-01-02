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

// Package anonreq holds the context mark of a request the boot-time
// sealed-window listener admitted without authentication. It is a leaf package
// so that the services which answer an anonymous caller differently (pkg/auth,
// pkg/ceremony) read the mark without compiling the per-transport verb tables
// of pkg/api/sealedwindow. That package's WithAnonymous and Anonymous set and
// read this same mark.
package anonreq

import "context"

// key is the context key Mark sets.
type key struct{}

// Mark returns ctx marked as an anonymous request.
func Mark(ctx context.Context) context.Context {
	return context.WithValue(ctx, key{}, true)
}

// Is reports whether ctx carries the mark Mark sets.
func Is(ctx context.Context) bool {
	v, _ := ctx.Value(key{}).(bool)
	return v
}
