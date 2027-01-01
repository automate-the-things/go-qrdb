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

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// maxRefusalBodyBytes bounds how much of a refusal's body the client reads:
// the server's JSON error is a sentence, and a peer that is not a qrdb node
// must not make the client buffer an unbounded reply.
const maxRefusalBodyBytes = 64 << 10

// refusalCodeByStatus names the wire code each auth-chain refusal status
// means: the server's verdict on the caller's credential, which the other
// transports return as the same typed refusal.
var refusalCodeByStatus = map[int]wire.Code{
	http.StatusUnauthorized: wire.CodeUnauthenticated,
	http.StatusForbidden:    wire.CodePermissionDenied,
	// The pre-authentication client-address limiter (go-qrdb#1197)
	// refuses before the JSON-RPC layer runs, so its 429 is an HTTP status.
	http.StatusTooManyRequests: wire.CodeResourceExhausted,
	// A node that could not finish checking the credential. Kept only when
	// the body names a qrdb reason (refusalBody): any other 503 may come
	// from a proxy and stays mcp-go's error.
	http.StatusServiceUnavailable: wire.CodeUnavailable,
}

// refusalCapture keeps the auth chain's HTTP refusal of a request whose
// context carries a refusalSlot. mcp-go reports a 401 as an
// authorization-required error and a 403 on initialize as a legacy SSE
// server, dropping the body that says why the caller was refused, so the
// caller reads the refusal from its slot instead. The refusal can come on
// any request, not only initialize: a server that serves no-login tools
// (pkg/api/publicverbs) answers initialize to a caller whose credential it
// refused, and refuses that credential at the first tools/call that needs
// an identity.
type refusalCapture struct {
	next http.RoundTripper
}

// RoundTrip sends r and, when r's context carries a refusalSlot, keeps the
// first reply of a status refusalCodeByStatus names in it as the typed
// refusal. The body is handed on unchanged.
func (c *refusalCapture) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := c.next.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	slot, ok := r.Context().Value(refusalSlotKey{}).(*refusalSlot)
	if !ok {
		return resp, nil
	}
	code, ok := refusalCodeByStatus[resp.StatusCode]
	if !ok {
		return resp, nil
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRefusalBodyBytes))
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if readErr != nil {
		return resp, nil
	}
	if code == wire.CodeUnavailable && refusalBody(body).Code == "" {
		return resp, nil
	}
	slot.refusal.CompareAndSwap(nil, httpRefusal(slot.method, code, resp, body))
	return resp, nil
}

// refusalSlotKey is the context key of a call's refusalSlot.
type refusalSlotKey struct{}

// refusalSlot holds the typed refusal of one call: initialize or one
// tools/call. Each call has its own, so concurrent calls never read each
// other's refusal.
type refusalSlot struct {
	method  string
	refusal atomic.Pointer[capturedRefusal]
}

// withRefusalSlot returns ctx carrying a new slot for the call named method,
// and the slot.
func withRefusalSlot(ctx context.Context, method string) (context.Context, *refusalSlot) {
	slot := &refusalSlot{method: method}
	return context.WithValue(ctx, refusalSlotKey{}, slot), slot
}

// Refusal returns the typed refusal (a *transport.RequestError) the call
// was answered with, or nil when none came.
func (s *refusalSlot) Refusal() error {
	if r := s.refusal.Load(); r != nil {
		return r.err
	}
	return nil
}

// refusalBody decodes a refusal's JSON error body. Code and Metadata are set
// only for a refusal of qrdb's own (ErrorResponse.IsRefusal): another
// domain's code is not read.
func refusalBody(body []byte) transport.ErrorResponse {
	var errResp transport.ErrorResponse
	if json.Unmarshal(body, &errResp) != nil {
		// A body that fails to decode may still have filled some fields
		// (a Code before a Domain of the wrong type): none of them is read.
		return transport.ErrorResponse{}
	}
	if !errResp.IsRefusal() {
		errResp.Code, errResp.Metadata = "", nil
	}
	return errResp
}

// httpRefusal builds the typed refusal of the call named method from the
// server's JSON error body (transport.ErrorResponse, the body REST's auth
// chain refuses with too) and its Retry-After header, through the mapping
// every MCP tool refusal takes.
func httpRefusal(method string, code wire.Code, resp *http.Response, body []byte) *capturedRefusal {
	errResp := refusalBody(body)
	msg := strings.TrimSpace(string(body))
	if errResp.Error != "" {
		msg = errResp.Error
	}
	if msg == "" {
		msg = resp.Status
	}
	return &capturedRefusal{err: mapToolError(method, &wire.ErrorPayload{
		Code:              code,
		Message:           msg,
		RetryAfterSeconds: retryAfterSeconds(resp.Header.Get("Retry-After")),
		Reason:            errResp.Code,
		Metadata:          errResp.Metadata,
	})}
}

// capturedRefusal holds the typed refusal a slot kept.
type capturedRefusal struct {
	err error
}

// retryAfterSeconds reads a Retry-After header (RFC 9110 §10.2.3) in either
// form, delay-seconds or HTTP-date, as whole seconds; zero when absent,
// malformed or not in the future.
func retryAfterSeconds(v string) int64 {
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(v, 10, 64); err == nil {
		return max(secs, 0)
	}
	if at, err := http.ParseTime(v); err == nil {
		if d := time.Until(at); d > 0 {
			return int64((d + time.Second - 1) / time.Second)
		}
	}
	return 0
}
