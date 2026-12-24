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
