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
	"testing"
	"time"
)

// deliveryDeadline bounds every wait for an asynchronously delivered watch
// response. It is a failure report, not synchronisation: the tests wait on the
// stream's sent signal, and this only decides how long a genuinely stuck
// delivery is allowed to look like a slow one. It is deliberately far larger
// than any delivery takes, because the 50-100 ms sleeps it replaced were sized
// for an idle host and went red on a busy one (#309).
const deliveryDeadline = 10 * time.Second

// waitResponses blocks until the stream has received at least n responses and
// returns every response it holds, failing the test with the count actually
// observed if the deadline passes first. Send ticks stream.sent, so every wake
// re-reads the slice; one pending tick is enough to guarantee another look.
//
// The loop lives here rather than as a method on the double, because
// testing_manager.go is compiled into the package proper: a method there whose
// only callers are _test.go files is dead code in the non-test build, and
// golangci-lint's unused check says so.
//
// This file carries no build constraint on purpose: it is called from both the
// unconstrained tests and the +integration ones, and a helper's constraint must
// be a superset of every caller's.
func waitResponses(t *testing.T, stream *mockManagerWatchStream, n int) []*ManagerWatchResponse {
	t.Helper()
	deadline := time.After(deliveryDeadline)
	for {
		got := stream.getResponses()
		if len(got) >= n {
			return got
		}
		select {
		case <-stream.sent:
		case <-deadline:
			got = stream.getResponses()
			t.Fatalf("timed out after %v waiting for %d watch responses; stream holds %d", deliveryDeadline, n, len(got))
			return got
		}
	}
}
