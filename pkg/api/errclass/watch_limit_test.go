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

package errclass

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

func TestClassify_WatcherLimitIsResourceExhausted(t *testing.T) {
	limit := &watch.WatcherLimitError{Max: 2}
	cases := []struct {
		name string
		err  error
	}{
		{"bare", limit},
		{"wrapped", &watch.WatchCreateError{Cause: limit}},
	}
	for _, tc := range cases {
		if got := Classify(tc.err); got != ResourceExhausted {
			t.Errorf("%s: Classify(%T) = %v, want %v", tc.name, tc.err, got, ResourceExhausted)
		}
	}
}

func TestClassify_WatcherLimitRowClaimsNoOtherWatchError(t *testing.T) {
	for _, err := range []error{watch.ErrCompacted, &watch.HubClosedError{}} {
		if got := Classify(err); got == ResourceExhausted {
			t.Errorf("Classify(%T) = ResourceExhausted; the watcher-limit row must claim only *watch.WatcherLimitError", err)
		}
	}
}
