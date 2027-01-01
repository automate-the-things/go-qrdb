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

// Package sealedctx holds the context mark of an anonymous request. It is
// apart from pkg/api/sealedwindow, whose gates set the mark, so that
// pkg/service reads it without compiling the API packages into an embedded
// node.
package sealedctx

import "context"

// anonymousKey is the context key WithAnonymous sets.
type anonymousKey struct{}

// WithAnonymous marks ctx as a request that carries no identity.
func WithAnonymous(ctx context.Context) context.Context {
	return context.WithValue(ctx, anonymousKey{}, true)
}

// Anonymous reports whether ctx carries the WithAnonymous mark.
func Anonymous(ctx context.Context) bool {
	v, _ := ctx.Value(anonymousKey{}).(bool)
	return v
}
