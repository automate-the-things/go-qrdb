// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// A sealed node answers 503 with the SEALED code; the SDK reports it as
// *transport.BarrierSealedError so a caller can tell "up and sealed" from a
// node that is not ready.
func TestDecodeErrorResponse_SealedRefusal(t *testing.T) {
	tr := &Transport{}
	resp := jsonResponse(http.StatusServiceUnavailable, `{"error":"barrier sealed","code":"SEALED"}`)
	defer func() { _ = resp.Body.Close() }()
	err := tr.decodeErrorResponse("Get", resp)
	if !transport.IsBarrierSealed(err) {
		t.Fatalf("err = %T %v, want *transport.BarrierSealedError", err, err)
	}
	if !strings.Contains(err.Error(), "barrier sealed") {
		t.Errorf("message = %q, want the server's", err.Error())
	}
}

// A 503 without the SEALED code, or SEALED on another status, is not the
// sealed refusal.
func TestDecodeErrorResponse_NotSealedWithoutBoth(t *testing.T) {
	tr := &Transport{}
	for name, c := range map[string]struct {
		status int
		body   string
	}{
		"503 without code": {http.StatusServiceUnavailable, `{"error":"not ready"}`},
		"503 other code":   {http.StatusServiceUnavailable, `{"error":"draining","code":"DRAINING"}`},
		"500 sealed code":  {http.StatusInternalServerError, `{"error":"barrier sealed","code":"SEALED"}`},
	} {
		resp := jsonResponse(c.status, c.body)
		err := tr.decodeErrorResponse("Get", resp)
		_ = resp.Body.Close()
		if transport.IsBarrierSealed(err) {
			t.Errorf("%s: reported as sealed: %v", name, err)
		}
	}
}

// TestRequest_ForeignDomainCodeIsNotQrdbs: a module method refusing 503 with
// another domain's SEALED or BARRIER_NOT_INITIALIZED is that domain's reason, so
// Request rebuilds no qrdb error from it and leaves RequestError's Reason
// empty; the same code with no domain, or qrdb's own, is qrdb's refusal
// (go-qrdb#2597 finding 4).
func TestRequest_ForeignDomainCodeIsNotQrdbs(t *testing.T) {
	for name, c := range map[string]struct {
		body       string
		wantSealed bool
		wantReason string
	}{
		"foreign SEALED":                  {`{"error":"vault sealed","code":"SEALED","domain":"example.com"}`, false, ""},
		"foreign BARRIER_NOT_INITIALIZED": {`{"error":"not mine","code":"BARRIER_NOT_INITIALIZED","domain":"example.com"}`, false, ""},
		"SEALED, no domain":               {`{"error":"barrier sealed","code":"SEALED"}`, true, ""},
		// A Domain that fails to decode leaves the Code decoded beside
		// it unread: the body is no refusal at all (review finding P1).
		"SEALED, domain undecodable": {`{"error":"x","code":"SEALED","domain":7}`, false, ""},
		"qrdb BARRIER_NOT_INITIALIZED": {`{"error":"no root key","code":"BARRIER_NOT_INITIALIZED","domain":"` + transport.RefusalDomain + `"}`,
			false, transport.ReasonBarrierNotInitialized},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(c.body))
			}))
			t.Cleanup(srv.Close)
			err := newWiredTransport(srv).Request(context.Background(), "mod/Call", nil, nil)
			if got := transport.IsBarrierSealed(err); got != c.wantSealed {
				t.Fatalf("IsBarrierSealed(%v) = %v, want %v", err, got, c.wantSealed)
			}
			if c.wantSealed {
				return
			}
			var reqErr *transport.RequestError
			if !errors.As(err, &reqErr) || reqErr.StatusCode != http.StatusServiceUnavailable || reqErr.Reason != c.wantReason {
				t.Fatalf("err = %#v, want a 503 *transport.RequestError with Reason %q", err, c.wantReason)
			}
			if got, want := errors.Is(err, seal.ErrNotInitialized), c.wantReason != ""; got != want {
				t.Fatalf("err = %v: seal.ErrNotInitialized rebuilt = %v, want %v", err, got, want)
			}
		})
	}
}
