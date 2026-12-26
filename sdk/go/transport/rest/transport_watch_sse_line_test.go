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

package rest

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestReadSSEWatchResponses_LineOverDefaultScannerLimit pins that one SSE
// line past bufio's 64 KiB default (one revision of a large transaction)
// is delivered, not dropped with a silently closed channel.
func TestReadSSEWatchResponses_LineOverDefaultScannerLimit(t *testing.T) {
	line := `data: {"revision":7,"pad":"` + strings.Repeat("x", 200*1024) + `"}`
	resp := &http.Response{Body: io.NopCloser(strings.NewReader(line + "\n\n"))}
	ch := make(chan transport.WatchResponse, 4)
	go readSSEWatchResponses(context.Background(), resp, ch)

	var got []transport.WatchResponse
	for r := range ch {
		got = append(got, r)
	}
	if len(got) != 1 {
		t.Fatalf("got %d responses, want 1: %+v", len(got), got)
	}
	if got[0].Canceled {
		t.Fatalf("response canceled: %q", got[0].CancelReason)
	}
}
