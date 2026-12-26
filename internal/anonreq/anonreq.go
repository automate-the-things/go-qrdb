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
