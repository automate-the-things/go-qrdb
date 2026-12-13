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

// Package watchmode marks a watch as a revision stream: a watch whose client
// is told revisions (an etcd watch, whose headers and progress responses
// vouch for every revision below them). The hub hands such a watch every
// event of a revision in one response and cancels it when a snapshot
// recovery replaces the store under it, since it may have missed changes.
//
// The mark travels on the watch's context, so the wrappers between a
// listener and the hub (namespace, admission, confinement) carry it without
// knowing of it, and it is internal: no caller outside the module selects
// these behaviours, and other transports' watches keep theirs.
package watchmode

import "context"

type revisionStreamKey struct{}

// WithRevisionStream returns ctx marked as the context of a revision-stream
// watch.
func WithRevisionStream(ctx context.Context) context.Context {
	return context.WithValue(ctx, revisionStreamKey{}, true)
}

// RevisionStream reports whether ctx is marked by WithRevisionStream.
func RevisionStream(ctx context.Context) bool {
	v, _ := ctx.Value(revisionStreamKey{}).(bool)
	return v
}
