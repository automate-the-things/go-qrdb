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

package lifecycle

import (
	"context"
	"errors"
	"testing"
)

func TestStartNodeWatchers_NothingToStart(t *testing.T) {
	for name, n := range map[string]*Node{"nil node": nil, "bare node": {}} {
		t.Run(name, func(t *testing.T) {
			if err := StartNodeWatchers(context.Background(), n); err != nil {
				t.Fatalf("StartNodeWatchers = %v, want nil", err)
			}
		})
	}
}

// Each watcher is started under the caller's context and is the node's own
// work, and a failure to start one is reported, not swallowed.
func TestStartNodeWatchers_StartsAndReportsEachWatcher(t *testing.T) {
	ctx := context.Background()
	watcher := newCertProviderWithWatch(nil)
	n := &Node{CertProv: watcher}
	if err := StartNodeWatchers(ctx, n); err != nil {
		t.Fatalf("StartNodeWatchers: %v", err)
	}
	if watcher.watchCalls != 1 {
		t.Fatalf("Key B eviction watch started %d times, want once", watcher.watchCalls)
	}
	if err := n.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-watcher.exited:
	default:
		t.Fatal("the Key B eviction watch was still running when Stop returned")
	}

	failing := newCertProviderWithWatch(errors.New("hub unavailable"))
	if err := StartNodeWatchers(ctx, &Node{CertProv: failing}); !errors.Is(err, failing.watchErr) {
		t.Fatalf("StartNodeWatchers = %v, want %v", err, failing.watchErr)
	}
}
