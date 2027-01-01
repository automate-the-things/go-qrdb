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

package watch

import (
	"context"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
)

// writeAtBoundary is a history at revision 0 whose first CurrentRevision read
// -- the replay boundary capture of the hub's first watch -- is followed at
// once by a write of revision 1, before the registration goes any further.
type writeAtBoundary struct {
	fakeHistory
	hub   *Hub
	once  sync.Once
	wrote chan struct{}
}

func (f *writeAtBoundary) CurrentRevision() int64 {
	f.once.Do(func() {
		counted := f.hub.WatchCount() != 0
		go func() {
			defer close(f.wrote)
			f.hub.NotifyPut([]byte("k"), &kv.KeyValue{Key: []byte("k"), Value: []byte("v1"), ModRevision: 1}, nil)
		}()
		// While the hub counts no watcher the notification returns without
		// the shard lock this registration holds, so the write can finish
		// inside the registration: let it. Once the watcher is counted the
		// notification needs that lock, and waiting here would deadlock.
		if !counted {
			<-f.wrote
		}
	})
	return 0
}

// TestWatch_StartRevision_WriteDuringFirstRegistrationIsDelivered: a write
// that commits after the hub's first watch captured its replay boundary is
// above that boundary, so the replay does not cover it and the live path must
// deliver it, even though the hub had no watcher a moment before (#2974).
func TestWatch_StartRevision_WriteDuringFirstRegistrationIsDelivered(t *testing.T) {
	for name, open := range map[string]func(context.Context, *Hub) (Watcher, error){
		"key": func(ctx context.Context, h *Hub) (Watcher, error) {
			return h.Watch(ctx, "k", WithStartRevision(1))
		},
		"prefix": func(ctx context.Context, h *Hub) (Watcher, error) {
			return h.WatchPrefix(ctx, "k", WithStartRevision(1))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := NewHub()
			defer h.Close()
			fh := &writeAtBoundary{hub: h, wrote: make(chan struct{})}
			h.SetHistory(fh)

			w, err := open(context.Background(), h)
			if err != nil {
				t.Fatalf("open watch: %v", err)
			}
			<-fh.wrote

			got := collectN(t, w, 2)
			if !got[0].Created || got[0].Revision != 0 {
				t.Fatalf("first response = %+v, want Created at revision 0", got[0])
			}
			if len(got[1].Events) != 1 || got[1].Revision != 1 {
				t.Fatalf("second response = %+v, want the event at revision 1", got[1])
			}
		})
	}
}
