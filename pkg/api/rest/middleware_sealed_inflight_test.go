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
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestSealedWindowListener_NoRequestInFlightAcrossUnseal pins the gate's
// time-of-check/time-of-use window. The listener's gate samples the barrier
// when a request arrives; a request admitted while sealed must not still be
// running when the barrier unseals, or it runs anonymously against an
// unsealed barrier. An unsealing request therefore waits for the anonymous
// requests already in flight, and every request admitted after it sees the
// barrier unsealed and is refused.
func TestSealedWindowListener_NoRequestInFlightAcrossUnseal(t *testing.T) {
	probe := newFakeSealed(true)
	entered := make(chan struct{})
	release := make(chan struct{})
	var sealedAtEnd atomic.Bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/barrier/quorum/begin":
			close(entered)
			<-release
			sealedAtEnd.Store(probe.IsSealed())
		case "/v1/barrier/unseal":
			probe.unseal()
		}
		w.WriteHeader(http.StatusOK)
	})
	gate := SealedWindowListenerMiddleware(probe, nil)(h)

	statusDone := make(chan int, 1)
	go func() {
		rr := httptest.NewRecorder()
		gate.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/barrier/quorum/begin", nil))
		statusDone <- rr.Code
	}()
	<-entered

	unsealDone := make(chan int, 1)
	go func() {
		rr := httptest.NewRecorder()
		gate.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/v1/barrier/unseal", nil))
		unsealDone <- rr.Code
	}()
	select {
	case <-unsealDone:
		close(release)
		<-statusDone
		t.Fatal("the barrier unsealed while an anonymous request admitted under seal was still in flight")
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	if code := <-statusDone; code != http.StatusOK {
		t.Fatalf("in-flight quorum request: %d", code)
	}
	if !sealedAtEnd.Load() {
		t.Fatal("the in-flight request ran past the unseal")
	}
	select {
	case code := <-unsealDone:
		if code != http.StatusOK {
			t.Fatalf("unseal: %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("unseal never ran after the in-flight request finished")
	}
	rr := httptest.NewRecorder()
	gate.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/v1/barrier/status", nil))
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("a request after the unseal: %d, want 503", rr.Code)
	}
}
