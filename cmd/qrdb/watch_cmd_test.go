//go:build !integration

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

package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// eventTypeString
// ---------------------------------------------------------------------------

func TestEventTypeString_PUT(t *testing.T) {
	got := eventTypeString(transport.EventPut)
	if got != "PUT" {
		t.Errorf("eventTypeString(EventPut) = %q, want PUT", got)
	}
}

func TestEventTypeString_DELETE(t *testing.T) {
	got := eventTypeString(transport.EventDelete)
	if got != "DELETE" {
		t.Errorf("eventTypeString(EventDelete) = %q, want DELETE", got)
	}
}

func TestEventTypeString_Unknown(t *testing.T) {
	got := eventTypeString(transport.EventType(99))
	if !strings.HasPrefix(got, "UNKNOWN") {
		t.Errorf("eventTypeString(unknown) = %q, want prefix UNKNOWN", got)
	}
}

// ---------------------------------------------------------------------------
// newWatchCmd — integration with mock watch service
// ---------------------------------------------------------------------------

// executeWatchCmd builds an embedded SDK client with a mock watch service,
// installs it as the package-level client, and executes the watch command.
// The context is canceled after startup to let the command exit.
func executeWatchCmd(t *testing.T, svc watchServiceForEmbedded, format string, args ...string) (string, error) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	return executeWatchCmdContext(ctx, t, svc, format, args...)
}

// executeWatchCmdContext is executeWatchCmd with the command's context, which
// the test cancels where a user would press Ctrl-C.
func executeWatchCmdContext(ctx context.Context, t *testing.T, svc watchServiceForEmbedded, format string, args ...string) (string, error) {
	t.Helper()

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(),
		embedded.WithWatchService(svc),
	)
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	sdkClient, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = sdkClient.Close() })

	oldClient := client
	oldWriter := outputWriter
	oldFormat := outputFormat
	t.Cleanup(func() {
		client = oldClient
		outputWriter = oldWriter
		outputFormat = oldFormat
	})

	client = sdkClient
	outputFormat = format
	var buf bytes.Buffer
	outputWriter = &buf

	cmd := newWatchCmd()
	cmd.SetOut(io.Discard)
	cmd.SetErr(os.Stderr)
	cmd.SetArgs(args)

	execErr := cmd.ExecuteContext(ctx)
	return buf.String(), execErr
}

// watchServiceForEmbedded is the service.WatchServicer interface alias for
// use in the embedded transport options.
type watchServiceForEmbedded = service.WatchServicer

// TestWatchCmd_ChannelClosed verifies that when the watch channel is closed
// (no events), the watch command exits without error.
func TestWatchCmd_ChannelClosed(t *testing.T) {
	svc := newMockWatchService()
	_, err := executeWatchCmd(t, svc, "table", "my-key")
	// When the mock channel closes after delivering one event, watch exits.
	if err != nil && err.Error() != "context canceled" {
		t.Fatalf("watch: %v", err)
	}
}

// TestWatchCmd_PrefixFlag verifies the --prefix flag exercises the WatchPrefix path.
func TestWatchCmd_PrefixFlag(t *testing.T) {
	svc := newMockWatchService()
	_, err := executeWatchCmd(t, svc, "table", "my-prefix/", "--prefix")
	if err != nil && err.Error() != "context canceled" {
		t.Fatalf("watch --prefix: %v", err)
	}
}

// TestWatchCmd_JSON verifies JSON output format in the watch command.
func TestWatchCmd_JSON(t *testing.T) {
	svc := newMockWatchService()
	_, err := executeWatchCmd(t, svc, "json", "my-key")
	if err != nil && err.Error() != "context canceled" {
		t.Fatalf("watch(json): %v", err)
	}
}

// TestWatchCmd_WithStartRevision exercises the --start-revision flag.
func TestWatchCmd_WithStartRevision(t *testing.T) {
	svc := newMockWatchService()
	_, err := executeWatchCmd(t, svc, "table", "my-key", "--start-revision", "5")
	if err != nil && err.Error() != "context canceled" {
		t.Fatalf("watch --start-revision: %v", err)
	}
}

// TestWatchCmd_PrevKV exercises the --prev-kv flag (with PrevKv populated).
func TestWatchCmd_PrevKV(t *testing.T) {
	svc := newMockWatchService()
	_, err := executeWatchCmd(t, svc, "table", "my-key", "--prev-kv")
	if err != nil && err.Error() != "context canceled" {
		t.Fatalf("watch --prev-kv: %v", err)
	}
}

// canceledWatchService returns a mock watch service whose watcher delivers one
// terminal response: the server ended the watch for reason.
func canceledWatchService(reason string) *mockWatchService {
	return &mockWatchService{
		watcher: newMockWatcher(watch.WatchResponse{
			WatchID:      1,
			Canceled:     true,
			CancelReason: reason,
		}),
	}
}

// TestWatchCmd_ServerCancelCompacted verifies that a watch the server ends
// because its start revision was compacted fails with the typed error, in
// both output formats, and prints nothing on the event stream.
func TestWatchCmd_ServerCancelCompacted(t *testing.T) {
	for _, format := range []string{"table", "json"} {
		t.Run(format, func(t *testing.T) {
			svc := canceledWatchService(watch.ErrCompacted.Error())
			out, err := executeWatchCmd(t, svc, format, "my-key", "--start-revision", "1")
			var compacted *transport.WatchCompactedError
			if !errors.As(err, &compacted) {
				t.Fatalf("watch error = %v (%T), want *transport.WatchCompactedError", err, err)
			}
			if compacted.Reason != watch.ErrCompacted.Error() {
				t.Errorf("Reason = %q, want %q", compacted.Reason, watch.ErrCompacted.Error())
			}
			if out != "" {
				t.Errorf("output = %q, want none", out)
			}
		})
	}
}

// TestWatchCmd_ServerCancelOtherReason verifies that a reason the SDK has no
// own type for still fails the command and keeps its text.
func TestWatchCmd_ServerCancelOtherReason(t *testing.T) {
	_, err := executeWatchCmd(t, canceledWatchService("server going away"), "table", "my-key")
	var canceled *transport.WatchCanceledError
	if !errors.As(err, &canceled) {
		t.Fatalf("watch error = %v (%T), want *transport.WatchCanceledError", err, err)
	}
	if canceled.Reason != "server going away" {
		t.Errorf("Reason = %q, want %q", canceled.Reason, "server going away")
	}
}

// TestWatchCmd_InterruptExitsZero verifies that canceling the command's
// context (Ctrl-C) while the watch is open is not a failure.
func TestWatchCmd_InterruptExitsZero(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	timer := time.AfterFunc(50*time.Millisecond, cancel)
	defer timer.Stop()

	out, err := executeWatchCmdContext(ctx, t, newBlockingWatchService(), "table", "my-key")
	if err != nil {
		t.Fatalf("interrupted watch: %v, want nil", err)
	}
	if out != "" {
		t.Errorf("output = %q, want none", out)
	}
}

// queuedCancelTransport is a transport whose watch channel already holds a
// terminal response, as the QUIC client leaves one when it sends without
// looking at the context.
type queuedCancelTransport struct {
	transport.Transport
}

func (queuedCancelTransport) Watch(context.Context, string, transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	ch := make(chan transport.WatchResponse, 1)
	ch <- transport.WatchResponse{Canceled: true, CancelReason: "stream reset"}
	return ch, nil
}

func (q queuedCancelTransport) WatchPrefix(ctx context.Context, prefix string, opts transport.WatchOptions) (<-chan transport.WatchResponse, error) {
	return q.Watch(ctx, prefix, opts)
}

// TestWatchCmd_InterruptWinsOverCancelResponse verifies that a terminal
// response a transport delivers because the local context ended does not turn
// Ctrl-C into a failure. The context and the response are both ready, so
// select picks either: over 100 runs it picks the response in some.
func TestWatchCmd_InterruptWinsOverCancelResponse(t *testing.T) {
	sdkClient, err := sdk.NewClient(queuedCancelTransport{})
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	oldClient := client
	t.Cleanup(func() { client = oldClient })
	client = sdkClient

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	for i := range 100 {
		cmd := newWatchCmd()
		cmd.SetOut(io.Discard)
		cmd.SetErr(io.Discard)
		cmd.SetArgs([]string{"my-key"})
		if err := cmd.ExecuteContext(ctx); err != nil {
			t.Fatalf("run %d: interrupted watch: %v, want nil", i, err)
		}
	}
}
