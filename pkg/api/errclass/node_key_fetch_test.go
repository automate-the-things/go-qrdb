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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
)

// A node that gives no node key when it is asked before a placement is stored
// is a retryable refusal, also when its answer timed out. Next to a node that
// shares no wire version, which a retry does not resolve, that one decides.
func TestClassify_NodeKeyFetchIsUnavailable(t *testing.T) {
	timedOut := errors.Join(clusterkeys.ErrNodeKeyFetch, context.DeadlineExceeded)
	for name, tc := range map[string]struct {
		err  error
		want Class
	}{
		"no answer":               {clusterkeys.ErrNodeKeyFetch, Unavailable},
		"timed out":               {timedOut, Unavailable},
		"and a wire-version peer": {errors.Join(timedOut, &clusterkeys.WireVersionError{PeerNode: "node-2"}), FailedPrecondition},
	} {
		if got := Classify(tc.err); got != tc.want {
			t.Errorf("%s: Classify = %v, want %v", name, got, tc.want)
		}
	}
}
