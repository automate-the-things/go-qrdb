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

// Package watchmode carries the watch behaviour a revision-reporting
// listener (the etcd Watch service) needs from pkg/watch, without adding it
// to pkg/watch's public surface. A watch opened under a context marked by
// RevisionStream is handed each live revision's matching events as one
// response, and is cancelled when a snapshot recovery replaces the store
// under it: its progress responses vouch for every revision below them, so
// it cannot live on across changes it never received. Native watches keep
// their per-event delivery and live on across a recovery.
package watchmode

import (
	"context"
	"errors"
)

// revisionStreamKey marks a context with RevisionStream.
type revisionStreamKey struct{}

// RevisionStream returns ctx marked so a watch opened under it is a
// revision stream (see the package doc).
func RevisionStream(ctx context.Context) context.Context {
	return context.WithValue(ctx, revisionStreamKey{}, true)
}

// IsRevisionStream reports whether ctx was marked by RevisionStream.
func IsRevisionStream(ctx context.Context) bool {
	v, _ := ctx.Value(revisionStreamKey{}).(bool)
	return v
}

// ErrRecovered ends a revision-stream watch when a snapshot recovery
// replaced the store under it and no revision of its keys was compacted: it
// may have missed changes, and its client can watch again from the revision
// after the last one it received.
var ErrRecovered = errors.New("qrdb/watch: store recovered from a snapshot; watch again from the last revision received")
