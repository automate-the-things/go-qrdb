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

package watch

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/watchrev"
)

var errStoreGone = errors.New("the store went away")

// openers opens the two kinds of watch a hub registers.
var openers = map[string]func(*Hub, context.Context, ...WatchOption) (Watcher, error){
	"Watch": func(h *Hub, ctx context.Context, opts ...WatchOption) (Watcher, error) {
		return h.Watch(ctx, "k", opts...)
	},
	"WatchPrefix": func(h *Hub, ctx context.Context, opts ...WatchOption) (Watcher, error) {
		return h.WatchPrefix(ctx, "k", opts...)
	},
}

// awaitEnd reads w until its channel closes.
func awaitEnd(t *testing.T, w Watcher) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case _, ok := <-w.Events():
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("the watch is still open on a closed hub")
		}
	}
}

func TestCloseHub_EndsAndRefusesWatchesWithTheCause(t *testing.T) {
	for name, open := range openers {
		t.Run(name, func(t *testing.T) {
			h := NewHub()
			w, err := open(h, context.Background())
			if err != nil {
				t.Fatal(err)
			}
			watchrev.CloseHub(h, errStoreGone)
			awaitEnd(t, w)
			if !errors.Is(w.Err(), errStoreGone) {
				t.Fatalf("Err = %v, want the cause of the close", w.Err())
			}
			// The first close decides: neither a later one nor a plain one
			// changes what a watch is refused with.
			watchrev.CloseHub(h, errors.New("a second cause"))
			h.Close()
			if _, err := open(h, context.Background()); !errors.Is(err, errStoreGone) {
				t.Fatalf("a watch on the closed hub: err = %v, want the cause of the close", err)
			}
		})
	}
}

func TestClose_EndsWatchesWithNoReason(t *testing.T) {
	h := NewHub()
	w, err := h.Watch(context.Background(), "k")
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	awaitEnd(t, w)
	if w.Err() != nil {
		t.Fatalf("Err = %v after a plain Close, want nil", w.Err())
	}
	watchrev.CloseHub(h, errStoreGone)
	var closed *HubClosedError
	if _, err := h.Watch(context.Background(), "k"); !errors.As(err, &closed) {
		t.Fatalf("a watch on the closed hub: err = %v, want HubClosedError", err)
	}
}

// closeOnly is a hub of another kind: it can only be closed.
type closeOnly struct{ closed bool }

func (c *closeOnly) Close() { c.closed = true }

func TestCloseHub_ClosesAnotherKindOfHub(t *testing.T) {
	c := &closeOnly{}
	watchrev.CloseHub(c, errStoreGone)
	if !c.closed {
		t.Fatal("CloseHub left the hub open")
	}
}

// A hub closed between a watch's first check and its registration: the watch
// must be refused, and its watcher slot given back. Registered, it would stay
// on the closed hub with nothing left to end it.
func TestWatch_HubClosedWhileOpening_IsRefused(t *testing.T) {
	for name, open := range openers {
		t.Run(name, func(t *testing.T) {
			limit := NewWatcherLimit(1)
			h := NewHub(WithWatcherLimit(limit))
			h.SetHistory(&swapOnPrepare{
				fakeHistory: threeRevisionsOfK(),
				onPrepare:   func() { watchrev.CloseHub(h, errStoreGone) },
			})
			w, err := open(h, counted(), WithStartRevision(1))
			if !errors.Is(err, errStoreGone) || w != nil {
				t.Fatalf("open = (%v, %v), want a refusal with the cause of the close", w, err)
			}
			if n := h.WatchCount(); n != 0 {
				t.Fatalf("WatchCount = %d on a closed hub, want 0", n)
			}
			if n := limit.Active(); n != 0 {
				t.Fatalf("the refused watch holds %d watcher slots, want 0", n)
			}
		})
	}
}
