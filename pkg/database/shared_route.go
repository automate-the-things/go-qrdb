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

package database

import "context"

// SharedRouteProbe reports whether the node's shared store holds any row
// under prefix: the route a named database was served from before it had a
// binding of its own (docs/databases/architecture.md, OD-10).
type SharedRouteProbe func(ctx context.Context, prefix string) (bool, error)

// SharedRouteProbeWiring is a backend factory that refuses to open a
// database over its own binding while rows remain on its old shared route,
// once it is given the probe that finds them.
type SharedRouteProbeWiring interface {
	SetSharedRouteProbe(probe SharedRouteProbe)
}

// SetSharedRouteProbe hands probe to the Manager's backend factory when the
// factory takes one (SharedRouteProbeWiring); any other factory has no old
// shared route and ignores it. It must be called before the databases are
// opened (OpenAll) and before the Manager is shared with concurrent callers.
func (m *Manager) SetSharedRouteProbe(probe SharedRouteProbe) {
	if w, ok := m.factory.(SharedRouteProbeWiring); ok {
		w.SetSharedRouteProbe(probe)
	}
}
