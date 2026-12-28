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

//go:build qrdb_ts

package sdk_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	quicapi "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	restapi "github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	unixapi "github.com/jeremyhahn/go-qrdb/pkg/api/unix"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

// tsStoreHost is a group of one: a proposal is applied to the store at once
// and a read is answered from it.
type tsStoreHost struct {
	service.Host // the methods a time-series call never uses

	mu    sync.Mutex
	state *engine.MVCCEngine
	index uint64
}

func (h *tsStoreHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.index++
	results := make([]sm.Result, 1)
	err := h.state.Update(ctx, []sm.Entry{{Index: h.index, Cmd: cmd}}, results)
	return results[0], err
}

func (h *tsStoreHost) SyncRead(ctx context.Context, _ uint64, query any) (any, error) {
	return h.state.Lookup(ctx, query)
}

func (h *tsStoreHost) ReadWithConsistency(ctx context.Context, _ uint64, query any, _ consistency.ReadOptions) (any, error) {
	return h.state.Lookup(ctx, query)
}

// boundsKV and boundsAdmin are the services a server needs to start. Only the
// health check of a connecting client reaches one of them.
type boundsKV struct{ service.KVServicer }

type boundsAdmin struct{ service.AdminServicer }

func (boundsAdmin) Health(context.Context) (*service.HealthStatus, error) {
	return &service.HealthStatus{Status: "ok"}, nil
}

// tsStoreService returns the time-series service over an empty store.
func tsStoreService(t *testing.T) service.TimeSeriesServicer {
	t.Helper()
	stg := memory.NewStorage()
	t.Cleanup(func() { _ = stg.Close() })
	ts, err := timeseries.New(stg)
	if err != nil {
		t.Fatalf("timeseries.New: %v", err)
	}
	state, err := engine.NewMVCCEngine(stg, engine.WithMVCCTimeSeries(ts))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() { _ = state.Close(context.Background()) })
	return service.NewTimeSeriesService(&tsStoreHost{state: state}, 1)
}

// apiServer is what the servers of the network transports share.
type apiServer interface {
	Start() error
	Stop()
	Addr() string
}

func startAPI(t *testing.T, srv apiServer) string {
	t.Helper()
	if err := srv.Start(); err != nil {
		t.Fatalf("start the server: %v", err)
	}
	t.Cleanup(srv.Stop)
	return srv.Addr()
}

// loopbackTLS returns the two sides of a TLS connection to 127.0.0.1.
func loopbackTLS(t *testing.T) (server, client *tls.Config) {
	t.Helper()
	hs := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(hs.Close)
	roots := x509.NewCertPool()
	roots.AddCert(hs.Certificate())
	return &tls.Config{Certificates: hs.TLS.Certificates, MinVersion: tls.VersionTLS13},
		&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13}
}

// tsClient is a connected transport with the time-series calls.
type tsClient interface {
	transport.TimeSeriesClient
	Connect(ctx context.Context) error
	Close() error
}

// timeSeriesClients returns, by name, a function that connects each SDK
// transport to its own server over svc.
func timeSeriesClients() map[string]func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
	const loopback = "127.0.0.1:0"
	return map[string]func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error){
		"rest": func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			server, client := loopbackTLS(t)
			addr := startAPI(t, restapi.NewServer(boundsKV{}, boundsAdmin{}, loopback, restapi.WithTLS(server), restapi.WithTimeSeries(svc)))
			return rest.New(transport.WithAddress("https://"+addr), transport.WithTLSConfig(client))
		},
		"grpc": func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			server, client := loopbackTLS(t)
			addr := startAPI(t, grpcapi.NewServer(boundsKV{}, boundsAdmin{}, loopback, grpcapi.WithTLS(server), grpcapi.WithTimeSeries(svc)))
			return grpctransport.New(transport.WithAddress(addr), transport.WithTLSConfig(client))
		},
		"quic": func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			server, client := loopbackTLS(t)
			addr := startAPI(t, quicapi.NewServer(boundsKV{}, boundsAdmin{}, loopback, quicapi.WithTLS(server), quicapi.WithTimeSeries(svc)))
			return quictransport.New(transport.WithAddress(addr), transport.WithTLSConfig(client))
		},
		"unix": func(t *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			server, client := loopbackTLS(t)
			// t.TempDir can be longer than a socket path may be.
			dir, err := os.MkdirTemp("", "ts")
			if err != nil {
				t.Fatalf("create the socket directory: %v", err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			path := filepath.Join(dir, "s.sock")
			startAPI(t, unixapi.NewServer(boundsKV{}, boundsAdmin{}, path, unixapi.WithTLS(server), unixapi.WithTimeSeries(svc)))
			return unixtransport.New(transport.WithAddress(path), transport.WithTLSConfig(client))
		},
		"mcp": func(_ *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			srv := mcpapi.NewServer(boundsKV{}, boundsAdmin{}, loopback, mcpapi.WithTimeSeries(svc))
			return mcptransport.NewInProcess(srv.MCPServer())
		},
		"embedded": func(_ *testing.T, svc service.TimeSeriesServicer) (tsClient, error) {
			return embedded.New(boundsKV{}, boundsAdmin{}, embedded.WithTimeSeriesService(svc))
		},
	}
}

func connectTimeSeries(t *testing.T, open func(*testing.T, service.TimeSeriesServicer) (tsClient, error)) tsClient {
	t.Helper()
	client, err := open(t, tsStoreService(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return client
}

// TestTimeSeriesDelete_BoundsAround1970 deletes with bounds below, at and
// above 0 through every client, its server and a store. A bound the caller
// gave is never read as no bound: that would delete points outside it.
func TestTimeSeriesDelete_BoundsAround1970(t *testing.T) {
	for name, open := range timeSeriesClients() {
		t.Run(name, func(t *testing.T) {
			client := connectTimeSeries(t, open)
			for _, tc := range []struct {
				name       string
				start, end *int64
				written    []int64
				left       []int64
			}{
				{name: "both before", start: new(int64(-2)), end: new(int64(-1)), written: []int64{-2, -1, 1}, left: []int64{1}},
				{name: "start before", start: new(int64(-1)), written: []int64{-2, -1, 1}, left: []int64{-2}},
				{name: "end before", end: new(int64(-1)), written: []int64{-2, -1, 1}, left: []int64{1}},
				{name: "start at 0", start: new(int64(0)), written: []int64{-1, 0, 1}, left: []int64{-1}},
				{name: "end at 0", end: new(int64(0)), written: []int64{-1, 0, 1}, left: []int64{1}},
				{name: "both at 0", start: new(int64(0)), end: new(int64(0)), written: []int64{-1, 0, 1}, left: []int64{-1, 1}},
				{name: "after", start: new(int64(1)), end: new(int64(2)), written: []int64{-1, 1, 2, 3}, left: []int64{-1, 3}},
				{name: "none", written: []int64{-1, 0, 1}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					metric := "m_" + strings.ReplaceAll(tc.name, " ", "_")
					points := make([]transport.TSDataPoint, 0, len(tc.written))
					for _, ns := range tc.written {
						points = append(points, transport.TSDataPoint{Metric: metric, Value: 1, TimestampNs: ns})
					}
					if err := client.TSWriteBatch(ctx, points); err != nil {
						t.Fatalf("TSWriteBatch: %v", err)
					}
					if _, err := client.TSDeleteSeries(ctx, &transport.TSDeleteRequest{Metric: metric, StartNs: tc.start, EndNs: tc.end}); err != nil {
						t.Fatalf("TSDeleteSeries: %v", err)
					}
					resp, err := client.TSQuery(ctx, &transport.TSQueryRequest{Metric: metric, StartNs: -9, EndNs: 9})
					if err != nil {
						t.Fatalf("TSQuery: %v", err)
					}
					var left []int64
					for _, p := range resp.Points {
						left = append(left, p.TimestampNs)
					}
					if !slices.Equal(left, tc.left) {
						t.Fatalf("points left at %v ns, want %v", left, tc.left)
					}
				})
			}
		})
	}
}

// TestTimeSeriesWrite_KeyTooLongIsABadRequest: the store's refusal of a point
// key over the limit reaches a REST caller as its own fault.
func TestTimeSeriesWrite_KeyTooLongIsABadRequest(t *testing.T) {
	client := connectTimeSeries(t, timeSeriesClients()["rest"])
	// Every zero byte takes two in the key.
	tags := []transport.TSTag{{Key: "k", Value: strings.Repeat("\x00", protocol.MaxClientKeyLength/2)}}
	err := client.TSWriteBatch(context.Background(), []transport.TSDataPoint{{Metric: "m", Value: 1, TimestampNs: 1, Tags: tags}})
	var refused *transport.RequestError
	if !errors.As(err, &refused) || refused.StatusCode != http.StatusBadRequest {
		t.Fatalf("TSWriteBatch = %T (%v), want a %d", err, err, http.StatusBadRequest)
	}
}
