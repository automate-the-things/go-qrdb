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

// No build constraint: errorBody is shared by tests in every build of this
// package.

package quic

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// errorBody is msg as the server frames it in an error frame with status st.
func errorBody(t *testing.T, st uint16, msg string) []byte {
	t.Helper()
	body, err := wire.EncodeErrorPayload(st, wire.ErrorPayload{Message: msg})
	if err != nil {
		t.Fatalf("encode error payload: %v", err)
	}
	return body
}

// TestMapWireError_ReadsTheMessageOutOfTheErrorPayload: the client shows the
// payload's message, not the encoded bytes, and a delay in the payload does
// not change the classification, which is the frame status's alone.
func TestMapWireError_ReadsTheMessageOutOfTheErrorPayload(t *testing.T) {
	body, err := wire.EncodeErrorPayload(wire.StatusResourceExhausted, wire.ErrorPayload{
		Message: "auth: SO PIN locked after repeated failures", RetryAfter: 3 * time.Second, HasRetryAfter: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	got := mapWireError("barrier.RekeyStart", wire.StatusResourceExhausted, body)
	var reqErr *transport.RequestError
	if !errors.As(got, &reqErr) || reqErr.StatusCode != int(wire.StatusResourceExhausted) {
		t.Fatalf("err = %T %v, want a RequestError carrying RESOURCE_EXHAUSTED", got, got)
	}
	if want := "resource exhausted: auth: SO PIN locked after repeated failures"; reqErr.Err.Error() != want {
		t.Fatalf("message %q, want %q", reqErr.Err.Error(), want)
	}
}

// TestMapWireError_MalformedBodyIsReportedNotShown: a body that is not an
// error payload -- a server speaking the retired bare-text frames, say -- is a
// RequestError carrying the decode failure and the status, never its bytes
// passed off as the server's message, and never a typed condition.
func TestMapWireError_MalformedBodyIsReportedNotShown(t *testing.T) {
	got := mapWireError("kv.Get", wire.StatusNotFound, []byte("\xffkey not found"))
	var decodeErr *wire.PayloadDecodeError
	if !errors.As(got, &decodeErr) {
		t.Fatalf("err = %T %v, want it to carry *wire.PayloadDecodeError", got, got)
	}
	if isWireNotFound(got) {
		t.Fatal("an undecodable body was classified as absence")
	}
	var reqErr *transport.RequestError
	if !errors.As(got, &reqErr) || reqErr.StatusCode != int(wire.StatusNotFound) {
		t.Fatalf("err = %v, want a RequestError carrying the frame's status", got)
	}
}

// TestWatchCancelReason: a watch error frame's reason is its payload's
// message; an undecodable one names the decode failure instead of its bytes.
func TestWatchCancelReason(t *testing.T) {
	if got := watchCancelReason(errorBody(t, wire.StatusOutOfRange, "compacted")); got != "compacted" {
		t.Fatalf("reason %q, want \"compacted\"", got)
	}
	if got := watchCancelReason([]byte("\xffbare")); !strings.Contains(got, "error payload decode failed") {
		t.Fatalf("reason %q, want the decode failure", got)
	}
}
