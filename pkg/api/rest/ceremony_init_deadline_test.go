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

//go:build !integration

package rest

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// testWriteTimeout is the listener's WriteTimeout in these tests, standing in
// for serverWriteTimeout.
const testWriteTimeout = 200 * time.Millisecond

// slowSealStrategy is a sealing strategy whose SealRootKey takes delay, or
// until its context ends.
type slowSealStrategy struct {
	seal.SealingStrategy
	delay atomic.Int64 // a time.Duration
}

func (s *slowSealStrategy) SealRootKey(ctx context.Context, rootKey []byte, creds seal.Credentials) (*seal.SealedRootKey, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(time.Duration(s.delay.Load())):
	}
	return s.SealingStrategy.SealRootKey(ctx, rootKey, creds)
}

// newSlowSealWindowServer is the sealed-window REST server over a real
// ceremony and system barrier whose seal takes strategy's delay.
func newSlowSealWindowServer(t *testing.T, delay time.Duration) (*Server, *slowSealStrategy, *seal.StorageBarrier) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	software, err := seal.NewSoftwareStrategy(context.Background(), []byte("test-master-password"))
	if err != nil {
		t.Fatal(err)
	}
	strategy := &slowSealStrategy{SealingStrategy: software}
	strategy.delay.Store(int64(delay))
	barrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "test/root-key"}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, logger)
	if err != nil {
		t.Fatal(err)
	}
	core.SetPINBackend(pintest.NewBackend(t))
	core.SetTrustDomain(authtest.ClientTrustDomain)
	s := NewSealedWindowServer(":0", nil, service.NewCeremonyService(core), nil,
		fixedListenerProbe{sealed: true, enrollment: true}, WithCeremonyCA(newRealCeremonyCA(t)))
	return s, strategy, barrier
}

// serveShortWriteTimeout serves h over TLS, on HTTP/2 or HTTP/1.1, with
// testWriteTimeout as its write and read timeouts: the listener sets both, and
// a read timeout passing must not cut a running initialize short either.
func serveShortWriteTimeout(t *testing.T, h http.Handler, http2 bool) *httptest.Server {
	t.Helper()
	ts := httptest.NewUnstartedServer(h)
	ts.EnableHTTP2 = http2
	ts.Config.ReadTimeout = testWriteTimeout
	ts.Config.WriteTimeout = testWriteTimeout
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts
}

// postCeremonyInitialize posts one initialize and returns its answer; a reset
// stream or a dropped connection fails the test.
func postCeremonyInitialize(t *testing.T, ts *httptest.Server, wantProto int) (int, string) {
	t.Helper()
	resp, err := ts.Client().Post(ts.URL+"/v1/ceremony/initialize", "application/json",
		strings.NewReader(`{"so_pin":"test-so-pin","user_pin":"test-user-pin","hostname":"db.example.com","admin_generate":true}`))
	if err != nil {
		t.Fatalf("initialize was not answered: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.ProtoMajor != wantProto {
		t.Fatalf("served over HTTP/%d, want HTTP/%d", resp.ProtoMajor, wantProto)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	return resp.StatusCode, string(body)
}

// TestHandleCeremonyInitialize_OutlastsWriteTimeout: on the sealed-window
// listener, a system barrier initialize slower than the listener's
// WriteTimeout is answered, not reset and cancelled part-way (#2678).
func TestHandleCeremonyInitialize_OutlastsWriteTimeout(t *testing.T) {
	for name, proto := range map[string]int{"HTTP/2": 2, "HTTP/1.1": 1} {
		t.Run(name, func(t *testing.T) {
			s, _, barrier := newSlowSealWindowServer(t, 4*testWriteTimeout)
			ts := serveShortWriteTimeout(t, s.Handler(), proto == 2)

			code, body := postCeremonyInitialize(t, ts, proto)
			if code != http.StatusOK {
				t.Fatalf("status = %d, want 200: %s", code, body)
			}
			if barrier.IsSealed() {
				t.Fatal("the initialize was answered 200 with the barrier still sealed")
			}
		})
	}
}

// TestHandleCeremonyInitialize_BoundIsTypedAndRetryable: an initialize that
// runs past ceremonyInitBound is answered with a 503 naming the bound, past
// the listener's WriteTimeout, and leaves the barrier uninitialized, so the
// same request sent again initializes it.
func TestHandleCeremonyInitialize_BoundIsTypedAndRetryable(t *testing.T) {
	s, strategy, barrier := newSlowSealWindowServer(t, time.Minute)
	// The first request arrives with little of its bound left, still more
	// than the listener's WriteTimeout.
	var late atomic.Bool
	late.Store(true)
	h := requestStartMiddleware(func() time.Time {
		if late.Load() {
			return time.Now().Add(-ceremonyInitBound + 4*testWriteTimeout)
		}
		return time.Now()
	}, http.HandlerFunc(s.dispatch))
	ts := serveShortWriteTimeout(t, h, true)

	code, body := postCeremonyInitialize(t, ts, 2)
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "bound ran out") {
		t.Fatalf("answer = %d %s, want a 503 naming the bound", code, body)
	}
	if !barrier.IsSealed() {
		t.Fatal("the initialize that ran out of time left the barrier unsealed")
	}

	late.Store(false)
	strategy.delay.Store(0)
	if code, body = postCeremonyInitialize(t, ts, 2); code != http.StatusOK {
		t.Fatalf("retry = %d, want 200: %s", code, body)
	}
	if barrier.IsSealed() {
		t.Fatal("the retry was answered 200 with the barrier still sealed")
	}
}

// deadlineCeremonyService records the deadline its initialize ran under and
// answers err, or the context's error once wait is set.
type deadlineCeremonyService struct {
	*coverageCeremonyService
	deadline time.Time
	wait     bool
}

func (d *deadlineCeremonyService) CeremonyInitialize(ctx context.Context, ca ceremony.CeremonyCA, opts *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	d.deadline, _ = ctx.Deadline()
	if d.wait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return d.coverageCeremonyService.CeremonyInitialize(ctx, ca, opts)
}

// TestHandleCeremonyInitialize_BoundsCountFromArrival: the service's deadline
// and the write deadline past it both count from the request's arrival.
func TestHandleCeremonyInitialize_BoundsCountFromArrival(t *testing.T) {
	if ceremonyInitBound <= serverWriteTimeout || ceremonyInitWriteBound <= ceremonyInitBound {
		t.Fatalf("want WriteTimeout %v < bound %v < write bound %v",
			serverWriteTimeout, ceremonyInitBound, ceremonyInitWriteBound)
	}
	svc := &deadlineCeremonyService{coverageCeremonyService: newCoverageCeremonyService()}
	s := NewServer(nil, nil, ":0", WithCeremonyService(svc))
	arrival := time.Now().Add(-time.Second)
	h := requestStartMiddleware(func() time.Time { return arrival }, http.HandlerFunc(s.dispatch))

	rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/ceremony/initialize", strings.NewReader(`{}`)))

	assertStatus(t, rec.ResponseRecorder, http.StatusOK)
	if want := arrival.Add(ceremonyInitBound); !svc.deadline.Equal(want) {
		t.Fatalf("service deadline = %v past arrival, want %v", svc.deadline.Sub(arrival), ceremonyInitBound)
	}
	if want := arrival.Add(ceremonyInitWriteBound); !rec.deadline.Equal(want) {
		t.Fatalf("write deadline = %v past arrival, want %v", rec.deadline.Sub(arrival), ceremonyInitWriteBound)
	}
}

// TestHandleCeremonyInitialize_CallerDeadlineKeepsItsError: a caller's own
// expired context is not reported as the server's bound.
func TestHandleCeremonyInitialize_CallerDeadlineKeepsItsError(t *testing.T) {
	svc := &deadlineCeremonyService{coverageCeremonyService: newCoverageCeremonyService(), wait: true}
	s := NewServer(nil, nil, ":0", WithCeremonyService(svc))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	rec := httptest.NewRecorder()
	s.handleCeremonyInitialize(rec, httptest.NewRequest(http.MethodPost, "/v1/ceremony/initialize",
		strings.NewReader(`{}`)).WithContext(ctx))

	assertStatus(t, rec, http.StatusGatewayTimeout)
}
