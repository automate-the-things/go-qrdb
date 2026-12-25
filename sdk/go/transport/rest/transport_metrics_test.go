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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	restserver "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRESTRoundTrip_MetricsText reads /metrics through the REAL SDK REST
// client from the REAL pkg/api/rest.Server over a registry holding a counter
// and a histogram.
func TestRESTRoundTrip_MetricsText(t *testing.T) {
	reg := prometheus.NewRegistry()
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "lane_metrics_reads_total", Help: "Reads."})
	hist := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "lane_metrics_latency_seconds", Help: "Latency."})
	reg.MustRegister(counter, hist)
	counter.Add(3)
	hist.Observe(0.25)

	serverTLS, roots := generateRoundTripTLSConfig(t)
	srv := restserver.NewServer(nil, roundTripAdminStub{}, "127.0.0.1:0",
		restserver.WithGatherer(reg),
		restserver.WithTLS(serverTLS),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	cl := newRoundTripClient(t, "https://"+srv.Addr(), roots)

	reader, ok := any(cl).(transport.MetricsReader)
	if !ok {
		t.Fatal("the REST transport does not implement transport.MetricsReader")
	}
	text, err := reader.MetricsText(context.Background())
	if err != nil {
		t.Fatalf("MetricsText: %v", err)
	}
	for _, want := range []string{
		"# TYPE lane_metrics_reads_total counter",
		"lane_metrics_reads_total 3",
		"# TYPE lane_metrics_latency_seconds histogram",
		"lane_metrics_latency_seconds_count 1",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("MetricsText lacks %q:\n%s", want, text)
		}
	}
}

// metricsServer answers /metrics with status and body.
func metricsServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(transport.HealthResponse{Status: "ok"})
			return
		}
		if r.URL.Path != "/metrics" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		if status != http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestMetricsText_UnauthenticatedIsDecoded(t *testing.T) {
	srv := metricsServer(t, http.StatusUnauthorized, `{"error":"no credential presented"}`)
	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	_, err := rt.MetricsText(context.Background())
	if err == nil {
		t.Fatal("MetricsText answered 401 succeeded")
	}
	if !strings.Contains(err.Error(), "unauthenticated") || !strings.Contains(err.Error(), "no credential presented") {
		t.Fatalf("MetricsText 401 error = %q, want the decoded unauthenticated refusal", err)
	}
}

func TestMetricsText_OverCapIsRefused(t *testing.T) {
	old := maxMetricsTextBytes
	maxMetricsTextBytes = 16
	t.Cleanup(func() { maxMetricsTextBytes = old })

	srv := metricsServer(t, http.StatusOK, strings.Repeat("x", 17))
	rt := newTestTransport(t, srv.URL)
	defer rt.Close()

	_, err := rt.MetricsText(context.Background())
	var tooLarge *MetricsTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Limit != 16 {
		t.Fatalf("MetricsText over the cap = %v, want *MetricsTooLargeError{Limit: 16}", err)
	}
	if !strings.Contains(err.Error(), "16-byte") {
		t.Fatalf("error %q does not name the cap", err)
	}

	exact := metricsServer(t, http.StatusOK, strings.Repeat("y", 16))
	rt2 := newTestTransport(t, exact.URL)
	defer rt2.Close()
	if got, err := rt2.MetricsText(context.Background()); err != nil || len(got) != 16 {
		t.Fatalf("MetricsText at the cap = %d bytes, %v; want 16 bytes", len(got), err)
	}
}

func TestMetricsText_Closed(t *testing.T) {
	srv := metricsServer(t, http.StatusOK, "up 1\n")
	rt := newTestTransport(t, srv.URL)
	_ = rt.Close()

	var closed *transport.ClosedError
	if _, err := rt.MetricsText(context.Background()); !errors.As(err, &closed) {
		t.Fatalf("MetricsText on a closed transport = %v, want *transport.ClosedError", err)
	}
}
