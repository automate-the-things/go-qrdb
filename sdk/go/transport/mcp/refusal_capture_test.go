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
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusingServer answers every request with status, the given headers and
// body, as the auth chain answers a refused initialize.
func refusingServer(t *testing.T, status int, header map[string]string, body string) string {
	t.Helper()
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range header {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(hs.Close)
	return hs.URL
}

// connectRefused connects a transport to address and returns Connect's error.
func connectRefused(t *testing.T, address string) error {
	t.Helper()
	tr, err := New(transport.WithAddress(address), transport.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	err = tr.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded, want the refusal")
	}
	return err
}

func TestConnect_401InitializeIsTheTypedUnauthenticatedRefusal(t *testing.T) {
	const msg = "auth/middleware: no valid credentials provided"
	address := refusingServer(t, http.StatusUnauthorized, map[string]string{
		"Content-Type":     "application/json",
		"WWW-Authenticate": `Bearer realm="mcp"`,
	}, `{"error":"`+msg+`"}`)

	err := connectRefused(t, address)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("err = %T %v, want *transport.RequestError", err, err)
	}
	if reqErr.StatusCode != int(wire.CodeUnauthenticated) {
		t.Errorf("StatusCode = %d, want %d", reqErr.StatusCode, wire.CodeUnauthenticated)
	}
	if reqErr.Method != "initialize" {
		t.Errorf("Method = %q, want initialize", reqErr.Method)
	}
	if !strings.Contains(err.Error(), "unauthenticated: "+msg) {
		t.Errorf("err = %q, want the server's message", err)
	}
	var connErr *transport.ConnectionError
	if errors.As(err, &connErr) {
		t.Errorf("err is a ConnectionError, want the server's verdict: %v", err)
	}
}

func TestConnect_403InitializeIsTheTypedPermissionRefusal(t *testing.T) {
	const msg = "auth/middleware: user cannot authenticate: alice in tenant acme (lifecycle suspended)"
	address := refusingServer(t, http.StatusForbidden, map[string]string{
		"Content-Type": "application/json",
	}, `{"error":"`+msg+`"}`)

	err := connectRefused(t, address)
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("err = %T %v, want *transport.RequestError", err, err)
	}
	if reqErr.StatusCode != int(wire.CodePermissionDenied) {
		t.Errorf("StatusCode = %d, want %d", reqErr.StatusCode, wire.CodePermissionDenied)
	}
	if !strings.Contains(err.Error(), "permission denied: "+msg) {
		t.Errorf("err = %q, want the server's message", err)
	}
}

// TestConnect_ForeignDomainRefusalCodeIsNotQrdbs: a captured 403 or 429
// carrying a code qrdb recognises, with metadata, under another domain is
// that domain's reason: the status and message survive, Reason and Metadata
// stay empty and no typed qrdb error is rebuilt. Under qrdb's own domain the
// same body is qrdb's refusal (go-qrdb#2597 review).
func TestConnect_ForeignDomainRefusalCodeIsNotQrdbs(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
		for domain, qrdbs := range map[string]bool{"example.com": false, transport.RefusalDomain: true} {
			address := refusingServer(t, status, map[string]string{"Content-Type": "application/json"},
				`{"error":"module refused","code":"`+auth.ReasonSORoleRequired+`","metadata":{"tenant_id":"t1"},"domain":"`+domain+`"}`)

			err := connectRefused(t, address)
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) {
				t.Fatalf("%d %s: err = %T %v, want *transport.RequestError", status, domain, err, err)
			}
			var typed *auth.SORoleRequiredError
			if got := errors.As(err, &typed); got != qrdbs {
				t.Errorf("%d %s: typed SORoleRequiredError rebuilt = %v, want %v", status, domain, got, qrdbs)
			}
			if qrdbs {
				continue
			}
			if !strings.Contains(err.Error(), "module refused") {
				t.Errorf("%d %s: err = %q, want the server's message", status, domain, err)
			}
			if reqErr.StatusCode == 0 || reqErr.Reason != "" || reqErr.Metadata != nil {
				t.Errorf("%d %s: RequestError = %+v, want its status, no Reason and no Metadata", status, domain, reqErr)
			}
		}
	}
}

func TestConnect_RefusalCarriesRetryAfter(t *testing.T) {
	address := refusingServer(t, http.StatusForbidden, map[string]string{
		"Content-Type": "application/json",
		"Retry-After":  "3",
	}, `{"error":"refused"}`)

	var reqErr *transport.RequestError
	if err := connectRefused(t, address); !errors.As(err, &reqErr) {
		t.Fatalf("err = %T %v, want *transport.RequestError", err, err)
	}
	if reqErr.RetryAfter != 3*time.Second {
		t.Errorf("RetryAfter = %v, want 3s", reqErr.RetryAfter)
	}
}


// TestConnect_503TenantSealedIsTheTypedRefusal: a 503 during authentication
// whose body names TENANT_SEALED is the sealed tenant's refusal. A 503 that
// names no qrdb reason keeps the connection error.
func TestConnect_503TenantSealedIsTheTypedRefusal(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		sealed     bool
	}{
		{"qrdb's reason", `{"error":"tenant is sealed","code":"TENANT_SEALED"}`, true},
		{"no reason", `{"error":"tenant is sealed"}`, false},
		{"another domain's reason", `{"error":"busy","code":"TENANT_SEALED","domain":"example.com"}`, false},
		{"plain text", "upstream unavailable", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := connectRefused(t, refusingServer(t, http.StatusServiceUnavailable, map[string]string{"Retry-After": "3"}, tc.body))
			if got := transport.IsTenantSealed(err); got != tc.sealed {
				t.Fatalf("IsTenantSealed(%T %v) = %v, want %v", err, err, got, tc.sealed)
			}
			var connErr *transport.ConnectionError
			if got := errors.As(err, &connErr); got == tc.sealed {
				t.Fatalf("err = %T %v, ConnectionError = %v", err, err, got)
			}
			var reqErr *transport.RequestError
			if tc.sealed && (!errors.As(err, &reqErr) || reqErr.StatusCode != int(wire.CodeUnavailable) || reqErr.RetryAfter != 3*time.Second) {
				t.Fatalf("err = %#v, want UNAVAILABLE with the server's delay", err)
			}
		})
	}
}

func TestConnect_NonAuth4xxKeepsTheConnectionError(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			err := connectRefused(t, refusingServer(t, status, nil, "nope"))
			var connErr *transport.ConnectionError
			if !errors.As(err, &connErr) {
				t.Fatalf("err = %T %v, want *transport.ConnectionError", err, err)
			}
			var initErr *initializeError
			if !errors.As(err, &initErr) {
				t.Errorf("err = %v, want it to wrap initializeError", err)
			}
			var reqErr *transport.RequestError
			if errors.As(err, &reqErr) {
				t.Errorf("err = %v carries a RequestError for a non-auth %d", err, status)
			}
		})
	}
}

// roundTripRefused sends a POST to address through a refusalCapture with ctx.
func roundTripRefused(t *testing.T, ctx context.Context, address string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := (&refusalCapture{next: http.DefaultTransport}).RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	got, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return string(got)
}

func TestRefusalCapture_RequestWithoutSlotKeepsNothing(t *testing.T) {
	const body = `{"error":"refused"}`
	address := refusingServer(t, http.StatusUnauthorized, nil, body)
	_, slot := withRefusalSlot(context.Background(), "qrdb_get")
	if got := roundTripRefused(t, context.Background(), address); got != body {
		t.Errorf("body = %q, want %q", got, body)
	}
	if got := slot.Refusal(); got != nil {
		t.Errorf("Refusal = %v for a request that did not carry the slot, want nil", got)
	}
}

func TestRefusalCapture_BodyIsHandedOn(t *testing.T) {
	const body = `{"error":"refused"}`
	address := refusingServer(t, http.StatusUnauthorized, nil, body)
	ctx, slot := withRefusalSlot(context.Background(), "qrdb_get")
	if got := roundTripRefused(t, ctx, address); got != body {
		t.Errorf("body = %q, want %q", got, body)
	}
	var reqErr *transport.RequestError
	if err := slot.Refusal(); !errors.As(err, &reqErr) || reqErr.Method != "qrdb_get" {
		t.Errorf("Refusal = %v, want the 401 kept as qrdb_get's RequestError", err)
	}
}

func TestRefusalCapture_SuccessKeepsNothing(t *testing.T) {
	address := refusingServer(t, http.StatusOK, nil, `{}`)
	ctx, slot := withRefusalSlot(context.Background(), "qrdb_get")
	_ = roundTripRefused(t, ctx, address)
	if got := slot.Refusal(); got != nil {
		t.Errorf("Refusal = %v after a 200, want nil", got)
	}
}

// TestCallTool_401AfterInitializeIsTheTypedRefusal: a server that answers
// initialize and refuses the caller's credential at tools/call -- what a
// node serving no-login tools does with a refused certificate -- yields the
// server's typed refusal, not mcp-go's bare authorization-required error.
func TestCallTool_401AfterInitializeIsTheTypedRefusal(t *testing.T) {
	const msg = "auth/middleware: client certificate is invalid or unverified"
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		switch {
		case strings.Contains(string(raw), `"initialize"`):
			w.Header().Set("Content-Type", "application/json")
			var req struct {
				ID json.RawMessage `json:"id"`
			}
			if err := json.Unmarshal(raw, &req); err != nil || len(req.ID) == 0 {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":`+string(req.ID)+`,"result":{"protocolVersion":"2025-06-18","capabilities":{},"serverInfo":{"name":"qrdb","version":"test"}}}`)
		case strings.Contains(string(raw), `"tools/call"`):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":"`+msg+`"}`)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	}))
	t.Cleanup(hs.Close)

	tr, err := New(transport.WithAddress(hs.URL), transport.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	_, err = tr.Get(context.Background(), "k")
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("err = %T %v, want *transport.RequestError", err, err)
	}
	if reqErr.StatusCode != int(wire.CodeUnauthenticated) {
		t.Errorf("StatusCode = %d, want %d", reqErr.StatusCode, wire.CodeUnauthenticated)
	}
	if !strings.Contains(err.Error(), msg) {
		t.Errorf("err = %q, want the server's message", err)
	}
}

func TestHTTPRefusal_PlainTextBodyIsTheMessage(t *testing.T) {
	resp := &http.Response{Status: "401 Unauthorized", Header: http.Header{}}
	err := httpRefusal("initialize", wire.CodeUnauthenticated, resp, []byte("unauthorized\n")).err
	if !strings.Contains(err.Error(), "unauthenticated: unauthorized") {
		t.Errorf("err = %q, want the plain body as the message", err)
	}
	err = httpRefusal("initialize", wire.CodeUnauthenticated, resp, nil).err
	if !strings.Contains(err.Error(), "401 Unauthorized") {
		t.Errorf("err = %q, want the status line for an empty body", err)
	}
}

// TestHTTPRefusal_UndecodableBodyRebuildsNothing: a body whose Domain fails
// to decode leaves the Code decoded beside it unread, so no typed qrdb
// error is rebuilt and the raw body is the message (go-qrdb#2597 review).
func TestHTTPRefusal_UndecodableBodyRebuildsNothing(t *testing.T) {
	resp := &http.Response{Status: "403 Forbidden", Header: http.Header{}}
	body := `{"error":"x","code":"` + auth.ReasonSORoleRequired + `","metadata":{"tenant_id":"t1"},"domain":7}`
	err := httpRefusal("initialize", wire.CodePermissionDenied, resp, []byte(body)).err
	var typed *auth.SORoleRequiredError
	if errors.As(err, &typed) {
		t.Fatalf("err = %v, want no typed qrdb error from an undecodable body", err)
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) || reqErr.Reason != "" || reqErr.Metadata != nil || !strings.Contains(err.Error(), body) {
		t.Fatalf("err = %#v, want a RequestError with the raw body, no Reason and no Metadata", err)
	}
}

func TestRetryAfterSeconds(t *testing.T) {
	future := time.Now().Add(90 * time.Second).UTC().Format(http.TimeFormat)
	cases := []struct {
		in       string
		min, max int64
	}{
		{"", 0, 0},
		{"5", 5, 5},
		{"-4", 0, 0},
		{"soon", 0, 0},
		{"Mon, 01 Jan 2001 00:00:00 GMT", 0, 0},
		{future, 85, 91},
	}
	for _, tc := range cases {
		if got := retryAfterSeconds(tc.in); got < tc.min || got > tc.max {
			t.Errorf("retryAfterSeconds(%q) = %d, want [%d, %d]", tc.in, got, tc.min, tc.max)
		}
	}
}
