//go:build qrdb_embedded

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
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
)

// managerAdmin returns an AdminBinding whose connection manager's active
// profile is mc.
func managerAdmin(t *testing.T, mc *managedConnection) *AdminBinding {
	t.Helper()
	m := newTestConnectionManager(t)
	m.connections.Store(mc.profile.ID, mc)
	m.activeID.Store(mc.profile.ID)
	conn := NewConnectionBinding(testLogger(t))
	conn.SetManager(m)
	return NewAdminBinding(testLogger(t), conn)
}

// embeddedMetricsAdmin starts an embedded server and returns an AdminBinding
// whose active profile is that embedded server, as connectEmbedded sets it.
func embeddedMetricsAdmin(t *testing.T, backend string, raftEnabled bool) *AdminBinding {
	t.Helper()
	esb, conn := startEmbeddedWithMode(t, backend, raftEnabled)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	cl, err := conn.loadClient()
	if err != nil {
		t.Fatalf("loadClient: %v", err)
	}
	return managerAdmin(t, &managedConnection{
		profile: ConnectionProfile{ID: "embedded-1", Type: connectionTypeEmbedded},
		client:  cl,
		server:  esb,
	})
}

// parseMetricFamilies parses text as the Prometheus text exposition.
func parseMetricFamilies(t *testing.T, text string) map[string]bool {
	t.Helper()
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		t.Fatalf("Metrics() text does not parse: %v", err)
	}
	names := make(map[string]bool, len(families))
	for name := range families {
		names[name] = true
	}
	return names
}

func TestAdminBinding_MetricsEmbedded(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backend string
		raft    bool
	}{
		{name: "standalone", backend: "memory", raft: false},
		{name: "raft", backend: "pebble", raft: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admin := embeddedMetricsAdmin(t, tc.backend, tc.raft)
			text, err := admin.Metrics()
			if err != nil {
				t.Fatalf("Metrics: %v", err)
			}
			names := parseMetricFamilies(t, text)
			if !names["go_goroutines"] {
				t.Fatalf("Metrics() lacks the process registry's go_goroutines family")
			}
			// Every family the shared Raft registry holds is served too.
			raftFamilies, err := database.SharedRaftMetrics().Registry.Gather()
			if err != nil {
				t.Fatalf("gather raft registry: %v", err)
			}
			for _, mf := range raftFamilies {
				if !names[mf.GetName()] {
					t.Fatalf("Metrics() lacks the raft registry's %s family", mf.GetName())
				}
			}
		})
	}
}

// TestEmbeddedServerBinding_MetricsTextMatchesRESTMetrics pins one gatherer:
// on one running embedded node, the desktop binding's metrics text and the
// body the REST /metrics listener of a production-built server (server.New,
// no gatherer option) serves carry the same metric family names. A background
// series can appear between two scrapes, so a mismatch is rescraped a few
// times before it fails.
func TestEmbeddedServerBinding_MetricsTextMatchesRESTMetrics(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backend string
		raft    bool
	}{
		{name: "standalone", backend: "memory", raft: false},
		{name: "raft", backend: "pebble", raft: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			esb, _ := startEmbeddedWithMode(t, tc.backend, tc.raft)
			t.Cleanup(func() { _ = esb.StopEmbedded() })
			scrape := productionRESTMetrics(t)

			var bindingNames, restNames map[string]bool
			for attempt := 0; attempt < 5; attempt++ {
				text, err := esb.metricsText()
				if err != nil {
					t.Fatalf("metricsText: %v", err)
				}
				bindingNames = parseMetricFamilies(t, text)
				restNames = parseMetricFamilies(t, scrape())
				if metricNamesEqual(bindingNames, restNames) {
					break
				}
			}
			if len(bindingNames) == 0 {
				t.Fatal("metricsText carries no metric families")
			}
			for _, diff := range metricFamilyDiffs(bindingNames, restNames) {
				t.Error(diff)
			}
		})
	}
}

// TestEmbeddedServerBinding_MetricsTextParityFailsOnOneSidedSeries proves
// the parity comparison above is not vacuous. A counter registered in a
// second, separate registry is gathered by neither side; appending that
// registry's text to one side only must make metricFamilyDiffs, the helper
// the parity test reports through, name the counter, in either direction.
func TestEmbeddedServerBinding_MetricsTextParityFailsOnOneSidedSeries(t *testing.T) {
	esb, _ := startEmbeddedWithMode(t, "memory", false)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	scrape := productionRESTMetrics(t)

	const probe = "qrdb_parity_probe_total"
	second := prometheus.NewRegistry()
	counter := prometheus.NewCounter(prometheus.CounterOpts{
		Name: probe,
		Help: "Series registered only in a second registry.",
	})
	second.MustRegister(counter)
	counter.Inc()
	secondText := registryText(t, second)

	bindingText, err := esb.metricsText()
	if err != nil {
		t.Fatalf("metricsText: %v", err)
	}
	restText := scrape()
	bindingNames := parseMetricFamilies(t, bindingText)
	restNames := parseMetricFamilies(t, restText)
	if bindingNames[probe] || restNames[probe] {
		t.Fatalf("the second registry's %s reached a side unaided", probe)
	}

	for _, tc := range []struct {
		name    string
		binding map[string]bool
		rest    map[string]bool
		want    string
	}{
		{
			name:    "binding side only",
			binding: parseMetricFamilies(t, bindingText+secondText),
			rest:    restNames,
			want:    "metricsText family " + probe + " is not served on REST /metrics",
		},
		{
			name:    "REST side only",
			binding: bindingNames,
			rest:    parseMetricFamilies(t, restText+secondText),
			want:    "REST /metrics family " + probe + " is not in metricsText",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if metricNamesEqual(tc.binding, tc.rest) {
				t.Fatalf("metricNamesEqual reports parity with %s on one side", probe)
			}
			diffs := metricFamilyDiffs(tc.binding, tc.rest)
			if !slices.Contains(diffs, tc.want) {
				t.Fatalf("metricFamilyDiffs = %q, want it to contain %q", diffs, tc.want)
			}
		})
	}
}

// metricFamilyDiffs returns one message per metric family present on only
// one side of the parity comparison, sorted; it is empty when both sides
// serve the same families.
func metricFamilyDiffs(bindingNames, restNames map[string]bool) []string {
	var diffs []string
	for name := range bindingNames {
		if !restNames[name] {
			diffs = append(diffs, "metricsText family "+name+" is not served on REST /metrics")
		}
	}
	for name := range restNames {
		if !bindingNames[name] {
			diffs = append(diffs, "REST /metrics family "+name+" is not in metricsText")
		}
	}
	sort.Strings(diffs)
	return diffs
}

// registryText renders every family gathered from reg in the text
// exposition format, the way EmbeddedServerBinding.metricsText does.
func registryText(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather second registry: %v", err)
	}
	var out strings.Builder
	for _, mf := range families {
		if _, err := expfmt.MetricFamilyToText(&out, mf); err != nil {
			t.Fatalf("encode second registry: %v", err)
		}
	}
	return out.String()
}

// productionRESTMetrics starts a REST-only node server the way qrdbd and the
// SDK node build theirs -- server.New with no gatherer option, so /metrics is
// served through the server's own default -- and returns a function that
// scrapes its /metrics listener over TLS and returns the body.
func productionRESTMetrics(t *testing.T) func() string {
	t.Helper()
	certSrv := httptest.NewTLSServer(http.NotFoundHandler())
	certSrv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(certSrv.Certificate())

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	cfg := &qrdbconfig.Config{
		Server:    qrdbconfig.ServerConfig{Host: "127.0.0.1"},
		Protocols: qrdbconfig.ProtocolsConfig{REST: true},
	}
	srv := server.New(cfg, nil, nil,
		server.WithTLS(tlstest.Listener(t, nil, tlsconfig.ServerOptions{Certificates: certSrv.TLS.Certificates})),
		server.WithRESTListener(ln))
	if err := srv.Start(); err != nil {
		_ = ln.Close()
		t.Fatalf("server Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13},
	}}
	t.Cleanup(hc.CloseIdleConnections)
	url := "https://" + srv.RESTAddr() + "/metrics"
	return func() string {
		t.Helper()
		resp, err := hc.Get(url)
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read /metrics body: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /metrics status = %d; want %d: %s", resp.StatusCode, http.StatusOK, body)
		}
		return string(body)
	}
}

func metricNamesEqual(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if !b[name] {
			return false
		}
	}
	return true
}

func TestEmbeddedServerBinding_MetricsTextNotRunning(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))

	text, err := esb.metricsText()
	var serverErr *EmbeddedServerError
	if !errors.As(err, &serverErr) || serverErr.Op != "metrics" {
		t.Fatalf("metricsText on a server never started = %q, %v; want *EmbeddedServerError{Op: metrics}", text, err)
	}
	var notRunning *NotRunningError
	if !errors.As(err, &notRunning) {
		t.Fatalf("metricsText on a server never started = %v; want it to wrap *NotRunningError", err)
	}
}

func TestAdminBinding_MetricsNotConnected(t *testing.T) {
	withManager := NewConnectionBinding(testLogger(t))
	withManager.SetManager(newTestConnectionManager(t))
	for name, conn := range map[string]*ConnectionBinding{
		"manager":    withManager,
		"no manager": NewConnectionBinding(testLogger(t)),
	} {
		_, err := NewAdminBinding(testLogger(t), conn).Metrics()
		var notConnected *NotConnectedError
		if !errors.As(err, &notConnected) {
			t.Fatalf("%s: Metrics with no active connection = %v; want *NotConnectedError", name, err)
		}
	}
}

func TestAdminBinding_MetricsTransportWithoutReader(t *testing.T) {
	cl, err := newTestConnectionBinding(t, newMockKVService(), newMockAdminService()).loadClient()
	if err != nil {
		t.Fatalf("loadClient: %v", err)
	}
	if _, ok := cl.Admin().(transport.MetricsReader); ok {
		t.Fatal("the test transport implements MetricsReader; the case needs one that does not")
	}
	admin := managerAdmin(t, &managedConnection{
		profile: ConnectionProfile{ID: "remote-1", Type: connectionTypeExternal},
		client:  cl,
	})
	_, err = admin.Metrics()
	var unsupported *transport.CapabilityUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("Metrics over a transport without MetricsReader = %v; want *transport.CapabilityUnsupportedError", err)
	}
}

func TestAdminBinding_MetricsRemoteREST(t *testing.T) {
	const exposition = "# HELP lane_up Up.\n# TYPE lane_up gauge\nlane_up 1\n"
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(transport.HealthResponse{Status: "ok"})
		case "/metrics":
			_, _ = w.Write([]byte(exposition))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	pool := x509.NewCertPool()
	pool.AddCert(ts.Certificate())
	tr, err := rest.New(transport.WithAddress(ts.URL), transport.WithTLSConfig(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}))
	if err != nil {
		t.Fatalf("rest.New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	admin := managerAdmin(t, &managedConnection{
		profile: ConnectionProfile{ID: "remote-rest", Type: connectionTypeExternal, External: &ConnectionConfig{}},
		client:  cl,
	})
	text, err := admin.Metrics()
	if err != nil {
		t.Fatalf("Metrics over REST: %v", err)
	}
	if text != exposition {
		t.Fatalf("Metrics over REST = %q; want the served exposition %q", text, exposition)
	}
}
