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

package transport

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// classifyWatchReason / ClassifyWatchError
// ---------------------------------------------------------------------------

func TestClassifyWatchError_Compacted(t *testing.T) {
	// The exact text pkg/watch.ErrCompacted carries, as it would arrive
	// wrapped through a transport-specific request error.
	src := errors.New("qrdb/watch: required start revision has been compacted")

	got := ClassifyWatchError(src)

	var wce *WatchCompactedError
	if !errors.As(got, &wce) {
		t.Fatalf("ClassifyWatchError() = %T (%v), want *WatchCompactedError", got, got)
	}
	if wce.Reason != src.Error() {
		t.Errorf("Reason = %q, want %q", wce.Reason, src.Error())
	}
}

func TestClassifyWatchError_StartRevisionUnsupported(t *testing.T) {
	src := errors.New("qrdb/watch: start revision replay is not supported by this store")

	got := ClassifyWatchError(src)

	var wsue *WatchStartRevisionUnsupportedError
	if !errors.As(got, &wsue) {
		t.Fatalf("ClassifyWatchError() = %T (%v), want *WatchStartRevisionUnsupportedError", got, got)
	}
}

func TestClassifyWatchError_WrappedInRequestError(t *testing.T) {
	// Simulates how the compacted condition actually arrives client-side:
	// wrapped several layers deep behind transport-specific error types
	// (e.g. REST's RequestError, gRPC's status error text). Contains-based
	// matching must still find it.
	inner := errors.New("qrdb/watch: required start revision has been compacted")
	wrapped := &RequestError{Method: "Watch", StatusCode: 416, Err: inner}

	got := ClassifyWatchError(wrapped)

	var wce *WatchCompactedError
	if !errors.As(got, &wce) {
		t.Fatalf("ClassifyWatchError() = %T (%v), want *WatchCompactedError", got, got)
	}
}

func TestClassifyWatchError_UnknownReasonUnchanged(t *testing.T) {
	src := errors.New("some other server failure")

	got := ClassifyWatchError(src)

	if got != src {
		t.Fatalf("ClassifyWatchError() = %v, want unchanged %v", got, src)
	}
}

func TestClassifyWatchError_Nil(t *testing.T) {
	if got := ClassifyWatchError(nil); got != nil {
		t.Errorf("ClassifyWatchError(nil) = %v, want nil", got)
	}
}

// ---------------------------------------------------------------------------
// WatchResponse.Err
// ---------------------------------------------------------------------------

func TestWatchResponse_Err_NotCanceled(t *testing.T) {
	resp := WatchResponse{Canceled: false, CancelReason: "should be ignored"}
	if err := resp.Err(); err != nil {
		t.Errorf("Err() = %v, want nil for a non-terminal response", err)
	}
}

func TestWatchResponse_Err_Compacted(t *testing.T) {
	resp := WatchResponse{
		Canceled:     true,
		CancelReason: "qrdb/watch: required start revision has been compacted",
	}
	err := resp.Err()
	var wce *WatchCompactedError
	if !errors.As(err, &wce) {
		t.Fatalf("Err() = %T (%v), want *WatchCompactedError", err, err)
	}
}

func TestWatchResponse_Err_StartRevisionUnsupported(t *testing.T) {
	resp := WatchResponse{
		Canceled:     true,
		CancelReason: "qrdb/watch: start revision replay is not supported by this store",
	}
	err := resp.Err()
	var wsue *WatchStartRevisionUnsupportedError
	if !errors.As(err, &wsue) {
		t.Fatalf("Err() = %T (%v), want *WatchStartRevisionUnsupportedError", err, err)
	}
}

func TestWatchResponse_Err_GenericCancel(t *testing.T) {
	resp := WatchResponse{Canceled: true, CancelReason: "server shutting down"}
	err := resp.Err()
	var wce *WatchCanceledError
	if !errors.As(err, &wce) {
		t.Fatalf("Err() = %T (%v), want *WatchCanceledError", err, err)
	}
	if wce.Reason != "server shutting down" {
		t.Errorf("Reason = %q, want %q", wce.Reason, "server shutting down")
	}
}

// ---------------------------------------------------------------------------
// Error() text sanity
// ---------------------------------------------------------------------------

func TestWatchCompactedError_Error(t *testing.T) {
	err := &WatchCompactedError{Reason: "boom"}
	if err.Error() == "" {
		t.Error("Error() must not be empty")
	}
}

func TestWatchStartRevisionUnsupportedError_Error(t *testing.T) {
	err := &WatchStartRevisionUnsupportedError{Reason: "boom"}
	if err.Error() == "" {
		t.Error("Error() must not be empty")
	}
}

// watcherLimitReason is the node's own refusal text, so the classifier is
// tested against what a node sends rather than a copy of it.
var watcherLimitReason = (&watch.WatcherLimitError{Max: 3}).Error()

func TestClassifyWatchError_WatcherLimit(t *testing.T) {
	got := ClassifyWatchError(errors.New(watcherLimitReason))

	var wle *WatcherLimitError
	if !errors.As(got, &wle) {
		t.Fatalf("ClassifyWatchError() = %T (%v), want *WatcherLimitError", got, got)
	}
	if wle.Reason != watcherLimitReason {
		t.Fatalf("Reason = %q, want %q", wle.Reason, watcherLimitReason)
	}
}

func TestWatchResponse_Err_WatcherLimit(t *testing.T) {
	resp := WatchResponse{Canceled: true, CancelReason: watcherLimitReason}
	var wle *WatcherLimitError
	if err := resp.Err(); !errors.As(err, &wle) {
		t.Fatalf("Err() = %T (%v), want *WatcherLimitError", err, err)
	}
}

func TestWatcherLimitError_Error(t *testing.T) {
	err := &WatcherLimitError{Reason: "boom"}
	if got, want := err.Error(), "transport: watch refused: boom"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

// TestUnsupportedWatchReason_RoundTripsThroughErr: the reason a stream client
// builds from an Unimplemented refusal comes back out of Err as the typed
// CapabilityUnsupportedError carrying the server's message.
func TestUnsupportedWatchReason_RoundTripsThroughErr(t *testing.T) {
	reason := UnsupportedWatchReason("grpc: watch service is not configured")
	err := WatchResponse{Canceled: true, CancelReason: reason}.Err()
	var unsupported *CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Err() = %T (%v), want *CapabilityUnsupportedError", err, err)
	}
	if unsupported.Message != "grpc: watch service is not configured" {
		t.Errorf("Message = %q, want the server's message unchanged", unsupported.Message)
	}
}

// TestUnsupportedWatchReason_KeepsWatchHistoryConditions: an Unimplemented
// refusal that is the start-revision condition keeps its own, more specific
// type rather than being folded into the capability refusal.
func TestUnsupportedWatchReason_KeepsWatchHistoryConditions(t *testing.T) {
	msg := "qrdb/watch: start revision replay is not supported by this store"
	if got := UnsupportedWatchReason(msg); got != msg {
		t.Fatalf("UnsupportedWatchReason(%q) = %q, want it unchanged", msg, got)
	}
	err := WatchResponse{Canceled: true, CancelReason: msg}.Err()
	var wsue *WatchStartRevisionUnsupportedError
	if !errors.As(err, &wsue) {
		t.Fatalf("Err() = %T (%v), want *WatchStartRevisionUnsupportedError", err, err)
	}
}
