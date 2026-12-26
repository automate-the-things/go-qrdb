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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/sealedwindow"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
)

type fakeSealProbe struct {
	sealed, enrollment atomic.Bool
	sealedwindow.Admission
}

func (f *fakeSealProbe) IsSealed() bool                      { return f.sealed.Load() }
func (f *fakeSealProbe) EnrollmentOpen(context.Context) bool { return f.enrollment.Load() }
func (f *fakeSealProbe) seal()                               { f.sealed.Store(true) }
func (f *fakeSealProbe) unseal()                             { f.sealed.Store(false) }

func newFakeSealed(sealed bool) *fakeSealProbe {
	p := &fakeSealProbe{}
	if sealed {
		p.seal()
	}
	return p
}

// okHandler is the protected handler placed downstream of the
// middleware; if it runs, the request was permitted through.
var okHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok")
})

func TestSealedWindow_NilProbeIsPassthrough(t *testing.T) {
	mw := SealedWindowMiddleware(nil, nil)
	rr := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v1/kv/foo", nil)
	mw(okHandler).ServeHTTP(rr, r)
	if rr.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rr.Code)
	}
}

func TestSealedWindow_UnsealedIsPassthrough(t *testing.T) {
	mw := SealedWindowMiddleware(newFakeSealed(false), nil)
	rr := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/v1/kv/foo", nil)
	mw(okHandler).ServeHTTP(rr, r)
	if rr.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rr.Code)
	}
}

func TestSealedWindow_SealedNonAllowlistReturns503(t *testing.T) {
	probe := newFakeSealed(true)
	mw := SealedWindowMiddleware(probe, nil)
	for _, path := range []string{
		"/v1/kv/foo",
		"/v1/iam/users",
		"/v1/orchestrator/sessions",
		"/v1/vector/index",
	} {
		t.Run(path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, path, nil)
			mw(okHandler).ServeHTTP(rr, r)
			if rr.Code != http.StatusServiceUnavailable {
				t.Errorf("status = %d, want 503", rr.Code)
			}
			if got := rr.Header().Get("Retry-After"); got != "5" {
				t.Errorf("Retry-After = %q, want 5", got)
			}
			if got := rr.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			if !strings.Contains(rr.Body.String(), `"code":"SEALED"`) {
				t.Errorf("body = %q, want SEALED code", rr.Body.String())
			}
		})
	}
}

// stateSealProbe reports the two-valued seal state of sealedwindow.StateProbe.
type stateSealProbe struct{ sealed, unconfirmed bool }

func (p stateSealProbe) IsSealed() bool                        { return p.sealed }
func (p stateSealProbe) SealState() (sealed, unconfirmed bool) { return p.sealed, p.unconfirmed }

var _ sealedwindow.StateProbe = stateSealProbe{}

func TestSealedWindow_UnconfirmedIsNotSealed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		probe stateSealProbe
		code  string
		msg   string
	}{
		{"unconfirmed", stateSealProbe{sealed: true, unconfirmed: true}, replicaforward.ReasonSealStateUnconfirmed, (&clusterseal.SealStateUnconfirmedError{}).Error()},
		{"sealed", stateSealProbe{sealed: true}, "SEALED", "barrier sealed"},
	} {
		// A node the cluster holds or cuts off answers no status question:
		// barrier status is refused like a data route.
		for _, path := range []string{"/v1/kv/foo", "/v1/barrier/status"} {
			t.Run(tc.name+path, func(t *testing.T) {
				rr := httptest.NewRecorder()
				SealedWindowMiddleware(tc.probe, nil)(okHandler).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
				if rr.Code != http.StatusServiceUnavailable {
					t.Fatalf("status = %d, want 503", rr.Code)
				}
				if got := rr.Header().Get("Retry-After"); got != "5" {
					t.Errorf("Retry-After = %q, want 5", got)
				}
				var body struct{ Error, Code string }
				if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
					t.Fatalf("body %q: %v", rr.Body.String(), err)
				}
				if body.Code != tc.code || body.Error != tc.msg {
					t.Fatalf("body = %+v, want code %q error %q", body, tc.code, tc.msg)
				}
			})
		}
	}

	rr := httptest.NewRecorder()
	SealedWindowMiddleware(stateSealProbe{sealed: true, unconfirmed: true}, nil)(okHandler).ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/barrier/unseal", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("unconfirmed node, unseal call: %d, want 200", rr.Code)
	}
}

func TestSealedWindow_SealedAllowlistPasses(t *testing.T) {
	probe := newFakeSealed(true)
	mw := SealedWindowMiddleware(probe, nil)
	for _, req := range []struct {
		method, path string
		want         int
	}{
		{http.MethodPost, "/v1/barrier/unseal", http.StatusOK},
		{http.MethodPost, "/v1/barrier/officers/alice/claim/begin", http.StatusOK},
		{http.MethodPost, "/v1/barrier/quorum/begin", http.StatusOK},
		{http.MethodPost, "/v1/barrier/quorum/submit", http.StatusOK},
		// A regular listener sees a node that is already initialized, so
		// the first-boot verbs are refused as sealed there.
		{http.MethodPost, "/v1/barrier/initialize", http.StatusServiceUnavailable},
		{http.MethodPost, "/v1/barrier/shamir/initialize", http.StatusServiceUnavailable},
		{http.MethodPost, "/v1/barrier/officers", http.StatusServiceUnavailable},
		{http.MethodPost, "/v1/ceremony/sign-csr", http.StatusServiceUnavailable},
		// A sealed node answers no status and no health.
		{http.MethodGet, "/v1/barrier/status", http.StatusServiceUnavailable},
		{http.MethodGet, "/v1/health", http.StatusServiceUnavailable},
		{http.MethodGet, "/v1/status", http.StatusServiceUnavailable},
	} {
		t.Run(req.method+" "+req.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			r := httptest.NewRequest(req.method, req.path, nil)
			mw(okHandler).ServeHTTP(rr, r)
			if rr.Code != req.want {
				t.Errorf("%s %s status = %d, want %d", req.method, req.path, rr.Code, req.want)
			}
			if req.want == http.StatusServiceUnavailable && !strings.Contains(rr.Body.String(), `"code":"SEALED"`) {
				t.Errorf("body = %q, want SEALED code", rr.Body.String())
			}
		})
	}
}

// TestSealedWindow_SealedRefusesTrimmedVerbs pins the verbs removed from
// the allowlist. On the boot-time listener every allowlisted verb is
// anonymous; these are either refused by the service while sealed anyway
// (rekey, the recovery-key verbs), served post-unseal to authenticated
// callers (officer list), SO-only (external officer enrollment), or have no
// route at all.
func TestSealedWindow_SealedRefusesTrimmedVerbs(t *testing.T) {
	mw := SealedWindowMiddleware(newFakeSealed(true), nil)
	for _, req := range []struct{ method, path string }{
		{http.MethodGet, "/v1/barrier/officers"},
		{http.MethodDelete, "/v1/barrier/recovery"},
		{http.MethodPost, "/v1/barrier/recovery/generate"},
		{http.MethodGet, "/v1/barrier/recovery/status"},
		{http.MethodPost, "/v1/barrier/rekey"},
		{http.MethodPost, "/v1/barrier/shamir/verify"},
		{http.MethodPost, "/v1/init/enroll-external-officer"},
		{http.MethodGet, "/v1/bootstrap/auto"},
	} {
		t.Run(req.method+" "+req.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			r := httptest.NewRequest(req.method, req.path, nil)
			mw(okHandler).ServeHTTP(rr, r)
			if rr.Code != http.StatusServiceUnavailable {
				t.Errorf("%s %s status = %d, want 503", req.method, req.path, rr.Code)
			}
		})
	}
}

// TestSealedWindowListener_RefusesEverythingOnceUnsealed pins the boot-time
// listener's gate: it has no authentication behind it, so once the barrier
// is unsealed it refuses every request -- allowlisted ones included -- on
// the request itself.
func TestSealedWindowListener_RefusesEverythingOnceUnsealed(t *testing.T) {
	probe := newFakeSealed(true)
	mw := SealedWindowListenerMiddleware(probe, nil)
	send := func(method, path string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		mw(okHandler).ServeHTTP(rr, httptest.NewRequest(method, path, nil))
		return rr
	}
	if rr := send(http.MethodPost, "/v1/barrier/unseal"); rr.Code != http.StatusOK {
		t.Fatalf("allowlisted verb while sealed: status = %d, want 200", rr.Code)
	}
	if rr := send(http.MethodGet, "/v1/credentials"); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("non-allowlisted route while sealed: status = %d, want 503", rr.Code)
	}
	probe.unseal()
	for _, req := range []struct{ method, path string }{
		{http.MethodPost, "/v1/barrier/unseal"},
		{http.MethodGet, "/v1/barrier/status"},
		{http.MethodDelete, "/v1/barrier/recovery"},
		{http.MethodGet, "/v1/credentials"},
	} {
		rr := send(req.method, req.path)
		if rr.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s after unseal: status = %d, want 503", req.method, req.path, rr.Code)
		}
		if !strings.Contains(rr.Body.String(), `"code":"SEALED_WINDOW_CLOSED"`) {
			t.Errorf("%s %s after unseal: body = %q, want SEALED_WINDOW_CLOSED", req.method, req.path, rr.Body.String())
		}
		if rr.Header().Get("Retry-After") == "" {
			t.Errorf("%s %s after unseal: no Retry-After", req.method, req.path)
		}
	}
}

// TestSealedWindowListener_ClosesConnectionWhenTheWindowEnds: the listener is
// torn down once the barrier unseals, so a response that may end the window
// (a Transition verb) or follows its end carries the HTTP/1.1 close option
// (RFC 9112 §9.6); no other response does, and HTTP/2 never carries it.
func TestSealedWindowListener_ClosesConnectionWhenTheWindowEnds(t *testing.T) {
	probe := newFakeSealed(true)
	listener := SealedWindowListenerMiddleware(probe, nil)(okHandler)
	send := func(h http.Handler, protoMajor int, method, path string) string {
		req := httptest.NewRequest(method, path, nil)
		req.ProtoMajor = protoMajor
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr.Header().Get("Connection")
	}
	sealed := []struct {
		method, path, want string
	}{
		{http.MethodPost, "/v1/barrier/unseal", "close"},
		{http.MethodGet, "/v1/barrier/status", ""},
		{http.MethodGet, "/v1/credentials", ""},
	}
	for _, tc := range sealed {
		if got := send(listener, 1, tc.method, tc.path); got != tc.want {
			t.Errorf("sealed %s %s: Connection = %q, want %q", tc.method, tc.path, got, tc.want)
		}
	}
	if got := send(listener, 2, http.MethodPost, "/v1/barrier/unseal"); got != "" {
		t.Errorf("HTTP/2 unseal: Connection = %q, want none", got)
	}
	probe.unseal()
	for _, path := range []string{"/v1/barrier/status", "/v1/barrier/recovery"} {
		if got := send(listener, 1, http.MethodGet, path); got != "close" {
			t.Errorf("unsealed GET %s: Connection = %q, want close", path, got)
		}
	}
	if got := send(SealedWindowMiddleware(probe, nil)(okHandler), 1, http.MethodPost, "/v1/barrier/unseal"); got != "" {
		t.Errorf("regular listener unseal: Connection = %q, want none", got)
	}
}

// TestSealedWindowListener_NilProbeFailsClosed: without a probe the
// listener's gate cannot know the barrier is sealed, so it refuses.
func TestSealedWindowListener_NilProbeFailsClosed(t *testing.T) {
	rr := httptest.NewRecorder()
	SealedWindowListenerMiddleware(nil, nil)(okHandler).ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/barrier/status", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rr.Code)
	}
}

// TestServer_WithSealedWindowListener_InstallsListenerGate verifies the
// server option selects the listener's gate and that WithSealedWindowProbe
// applied after it restores the regular one.
func TestServer_WithSealedWindowListener_InstallsListenerGate(t *testing.T) {
	probe := newFakeSealed(false)
	s := &Server{}
	WithSealedWindowListener(probe)(s)
	if s.sealedWindowProbe == nil || s.sealedWindowListener == nil {
		t.Fatal("WithSealedWindowListener did not install the listener gate")
	}
	WithSealedWindowProbe(probe)(s)
	if s.sealedWindowListener != nil {
		t.Fatal("WithSealedWindowProbe applied last must install the regular gate")
	}
}

func TestSealedWindow_DynamicSealUnsealBehaviour(t *testing.T) {
	probe := newFakeSealed(false)
	mw := SealedWindowMiddleware(probe, nil)
	send := func() int {
		rr := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/v1/kv/foo", nil)
		mw(okHandler).ServeHTTP(rr, r)
		return rr.Code
	}
	if got := send(); got != http.StatusOK {
		t.Errorf("initial status = %d, want 200", got)
	}
	probe.seal()
	if got := send(); got != http.StatusServiceUnavailable {
		t.Errorf("after seal status = %d, want 503", got)
	}
	probe.unseal()
	if got := send(); got != http.StatusOK {
		t.Errorf("after unseal status = %d, want 200", got)
	}
}

func TestSealedWindow_CustomAllowlist(t *testing.T) {
	custom := []string{"/v1/custom/", "/v1/exact"}
	mw := SealedWindowMiddleware(newFakeSealed(true), custom)
	cases := []struct {
		path string
		want int
	}{
		{"/v1/custom/anything", http.StatusOK},
		{"/v1/exact", http.StatusOK},
		{"/v1/exact-but-prefixed", http.StatusServiceUnavailable},
		{"/v1/health", http.StatusServiceUnavailable},
	}
	for _, c := range cases {
		t.Run(c.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, c.path, nil)
			mw(okHandler).ServeHTTP(rr, r)
			if rr.Code != c.want {
				t.Errorf("status = %d, want %d", rr.Code, c.want)
			}
		})
	}
}

func TestRequestInAllowlist_PrefixExactAndMethod(t *testing.T) {
	allow := []string{"/v1/init/", "/v1/health", "POST /v1/officers"}
	cases := []struct {
		method, path string
		want         bool
	}{
		{http.MethodGet, "/v1/init/", true},
		{http.MethodGet, "/v1/init/anything", true},
		{http.MethodGet, "/v1/init", false},
		{http.MethodGet, "/v1/health", true},
		{http.MethodGet, "/v1/health/sub", false},
		{http.MethodPost, "/v1/officers", true},
		{http.MethodGet, "/v1/officers", false},
	}
	for _, c := range cases {
		if got := requestInAllowlist(httptest.NewRequest(c.method, c.path, nil), allow); got != c.want {
			t.Errorf("%s %s got=%v want=%v", c.method, c.path, got, c.want)
		}
	}
}

// TestSealedWindowListener_OfficerRegistrationFollowsEnrollment: on the
// boot-time listener, anonymous officer and recovery-officer registration is
// served while enrollment is open and refused 503 SEALED once it
// has closed; the claims and the regular gate are unaffected.
func TestSealedWindowListener_OfficerRegistrationFollowsEnrollment(t *testing.T) {
	probe := newFakeSealed(true)
	listener := SealedWindowListenerMiddleware(probe, nil)(okHandler)
	regular := SealedWindowMiddleware(probe, nil)(okHandler)
	send := func(h http.Handler, method, path string) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(method, path, nil))
		return rr
	}
	sealedRefusal := func(rr *httptest.ResponseRecorder) bool {
		return rr.Code == http.StatusServiceUnavailable && strings.Contains(rr.Body.String(), `"code":"SEALED"`)
	}
	paths := []string{"/v1/barrier/officers", "/v1/barrier/recovery/officers"}
	for _, path := range paths {
		if rr := send(listener, http.MethodPost, path); !sealedRefusal(rr) {
			t.Errorf("POST %s, enrollment closed: status %d body %q, want 503 SEALED", path, rr.Code, rr.Body.String())
		}
		if rr := send(regular, http.MethodPost, path); !sealedRefusal(rr) {
			t.Errorf("regular gate, POST %s: status %d body %q, want 503 SEALED", path, rr.Code, rr.Body.String())
		}
	}
	if rr := send(listener, http.MethodPost, "/v1/barrier/officers/alice/claim/begin"); rr.Code != http.StatusOK {
		t.Errorf("a claim with enrollment closed: status %d, want 200", rr.Code)
	}
	probe.enrollment.Store(true)
	for _, path := range paths {
		if rr := send(listener, http.MethodPost, path); rr.Code != http.StatusOK {
			t.Errorf("POST %s, enrollment open: status %d, want 200", path, rr.Code)
		}
		// A regular listener only ever sees an initialized node.
		if rr := send(regular, http.MethodPost, path); !sealedRefusal(rr) {
			t.Errorf("regular gate, POST %s, enrollment open: status %d, want 503 SEALED", path, rr.Code)
		}
	}
}

// TestSealedWindowGate_MarksListenerRequestsAnonymous: requests the boot-time
// listener admits carry the sealedwindow.Anonymous mark; a regular gate's do
// not.
func TestSealedWindowGate_MarksListenerRequestsAnonymous(t *testing.T) {
	probe := newFakeSealed(true)
	var anonymous bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		anonymous = sealedwindow.Anonymous(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	SealedWindowListenerMiddleware(probe, nil)(h).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/barrier/unseal", nil))
	if !anonymous {
		t.Error("the listener did not mark an admitted request anonymous")
	}
	SealedWindowMiddleware(probe, nil)(h).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/barrier/unseal", nil))
	if anonymous {
		t.Error("a regular gate marked a request anonymous")
	}
}

// TestSealedWindow_HolderRoutesAdmitOnlyTheClaims proves the sealed window
// admits a holder's claim steps and nothing else under the officer paths. The
// claims were admitted by an "/v1/barrier/officers/" prefix, which let
// POST /v1/barrier/officers/revoke -- a rekey that removes a holder -- through
// the sealed window too.
func TestSealedWindow_HolderRoutesAdmitOnlyTheClaims(t *testing.T) {
	// The boot-time listener with enrollment open, so the registration
	// routes are reachable and the route matching itself is what is tested.
	probe := newFakeSealed(true)
	probe.enrollment.Store(true)
	mw := SealedWindowListenerMiddleware(probe, nil)
	cases := []struct {
		path string
		want int
	}{
		{"/v1/barrier/officers/revoke", http.StatusServiceUnavailable},
		{"/v1/barrier/recovery/officers/revoke", http.StatusServiceUnavailable},
		{"/v1/barrier/officers/alice/claim/begin", http.StatusOK},
		{"/v1/barrier/officers/alice/claim/complete", http.StatusOK},
		{"/v1/barrier/recovery/officers/alice/claim/begin", http.StatusOK},
		{"/v1/barrier/recovery/officers/alice/claim/complete", http.StatusOK},
		{"/v1/barrier/officers", http.StatusOK},
		{"/v1/barrier/recovery/officers", http.StatusOK},
		{"/v1/barrier/officers/alice/claim/other", http.StatusServiceUnavailable},
		{"/v1/barrier/officers/alice/claim/begin/extra", http.StatusServiceUnavailable},
		{"/v1/barrier/officers//claim/begin", http.StatusServiceUnavailable},
		{"/v1/barrier/officers/alice", http.StatusServiceUnavailable},
	}
	for _, c := range cases {
		t.Run(c.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			mw(okHandler).ServeHTTP(rr, httptest.NewRequest(http.MethodPost, c.path, nil))
			if rr.Code != c.want {
				t.Errorf("status = %d, want %d", rr.Code, c.want)
			}
		})
	}
}

// TestSealedWindowGate_ClusterUnsealIsNeverAnonymous: cluster unseal passes
// the regular listener's closed gate -- a node held by a cluster seal must be
// able to clear it, behind authentication -- and the boot-time listener,
// whose every request is anonymous, refuses it.
func TestSealedWindowGate_ClusterUnsealIsNeverAnonymous(t *testing.T) {
	probe := newFakeSealed(true)
	probe.enrollment.Store(true)
	send := func(h http.Handler) *httptest.ResponseRecorder {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/barrier/cluster-unseal", nil))
		return rr
	}
	if rr := send(SealedWindowMiddleware(probe, nil)(okHandler)); rr.Code != http.StatusOK {
		t.Errorf("regular gate: status %d, want 200 (authentication decides)", rr.Code)
	}
	if rr := send(SealedWindowListenerMiddleware(probe, nil)(okHandler)); rr.Code != http.StatusServiceUnavailable || !strings.Contains(rr.Body.String(), `"code":"SEALED"`) {
		t.Errorf("boot-time listener: status %d body %q, want 503 SEALED", rr.Code, rr.Body.String())
	}
}
