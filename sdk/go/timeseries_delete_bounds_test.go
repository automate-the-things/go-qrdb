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
	"encoding/json"
	"errors"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/emptypb"

	grpcapi "github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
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
				{name: "start at 0, end after", start: new(int64(0)), end: new(int64(1)), written: []int64{-1, 0, 1, 2}, left: []int64{-1, 2}},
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

// olderGRPC is a server of wire version 3: it has no TSDeleteRange, and
// deleted counts the deletes it accepts.
type olderGRPC struct {
	pb.UnimplementedQRDBServiceServer
	deleted *atomic.Int64
}

func (olderGRPC) Health(context.Context, *emptypb.Empty) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Status: "ok"}, nil
}

func (s olderGRPC) TSDeleteSeries(context.Context, *pb.TSDeleteSeriesRequest) (*emptypb.Empty, error) {
	s.deleted.Add(1)
	return &emptypb.Empty{}, nil
}

// serveOlderGRPC serves olderGRPC on lis.
func serveOlderGRPC(t *testing.T, lis net.Listener, server *tls.Config, deleted *atomic.Int64) {
	t.Helper()
	desc := pb.QRDBService_ServiceDesc
	desc.Methods = slices.DeleteFunc(slices.Clone(desc.Methods), func(m grpc.MethodDesc) bool {
		return m.MethodName == "TSDeleteRange"
	})
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(server)))
	srv.RegisterService(&desc, olderGRPC{deleted: deleted})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
}

// olderServers returns, by name, a function that connects an SDK transport to
// a server that reads the bounds of a delete as wire version 3 did. The QUIC
// form is held by a test in the package of that transport.
func olderServers() map[string]func(t *testing.T, deleted *atomic.Int64) (tsClient, error) {
	return map[string]func(t *testing.T, deleted *atomic.Int64) (tsClient, error){
		"rest": func(t *testing.T, deleted *atomic.Int64) (tsClient, error) {
			server, client := loopbackTLS(t)
			hs := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					for _, bound := range []string{"start_ns", "end_ns"} {
						if v := r.URL.Query().Get(bound); v != "" {
							if _, err := strconv.ParseInt(v, 10, 64); err != nil {
								http.Error(w, `{"error":"invalid bound"}`, http.StatusBadRequest)
								return
							}
						}
					}
					deleted.Add(1)
				}
				_, _ = w.Write([]byte(`{"status":"ok"}`))
			}))
			hs.TLS = server
			hs.StartTLS()
			t.Cleanup(hs.Close)
			return rest.New(transport.WithAddress(hs.URL), transport.WithTLSConfig(client))
		},
		"grpc": func(t *testing.T, deleted *atomic.Int64) (tsClient, error) {
			server, client := loopbackTLS(t)
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			serveOlderGRPC(t, lis, server, deleted)
			return grpctransport.New(transport.WithAddress(lis.Addr().String()), transport.WithTLSConfig(client))
		},
		"unix": func(t *testing.T, deleted *atomic.Int64) (tsClient, error) {
			server, client := loopbackTLS(t)
			dir, err := os.MkdirTemp("", "ts")
			if err != nil {
				t.Fatalf("create the socket directory: %v", err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			path := filepath.Join(dir, "s.sock")
			lis, err := net.Listen("unix", path)
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			serveOlderGRPC(t, lis, server, deleted)
			return unixtransport.New(transport.WithAddress(path), transport.WithTLSConfig(client))
		},
		"mcp": func(_ *testing.T, deleted *atomic.Int64) (tsClient, error) {
			srv := mcpserver.NewMCPServer("older", "3")
			srv.AddTool(mcp.NewTool("qrdb_ts_delete_series"), func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				if mcp.ParseString(req, "metric", "") == "" {
					return mcp.NewToolResultError("metric is required"), nil
				}
				deleted.Add(1)
				return mcp.NewToolResultText("ok"), nil
			})
			return mcptransport.NewInProcess(srv)
		},
	}
}

// TestTimeSeriesDelete_OlderServer: a server that reads a bound in 1970 or
// before as no bound refuses such a delete and deletes nothing. The MCP tool
// of such a server reads its bounds through a float64, so it refuses a bound
// that one rounds too. Every other delete still works there.
func TestTimeSeriesDelete_OlderServer(t *testing.T) {
	for name, open := range olderServers() {
		t.Run(name, func(t *testing.T) {
			deleted := new(atomic.Int64)
			client, err := open(t, deleted)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			t.Cleanup(func() { _ = client.Close() })
			if err := client.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			for _, tc := range []struct {
				name       string
				start, end *int64
				refused    bool
			}{
				{name: "end at 0", end: new(int64(0)), refused: true},
				{name: "end before", end: new(int64(-2)), refused: true},
				{name: "start before", start: new(int64(-2)), refused: true},
				{name: "both at 0", start: new(int64(0)), end: new(int64(0)), refused: true},
				{name: "start at 0", start: new(int64(0)), refused: true},
				{name: "start at 0, end after", start: new(int64(0)), end: new(int64(5)), refused: true},
				{name: "after", start: new(int64(1)), end: new(int64(2))},
				{name: "start a float64 rounds", start: new(int64(9007199254740993)), refused: name == "mcp"},
				{name: "end a float64 rounds", start: new(int64(1)), end: new(int64(9007199254740993)), refused: name == "mcp"},
				{name: "none"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					before := deleted.Load()
					_, err := client.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{Metric: "m", StartNs: tc.start, EndNs: tc.end})
					if got := deleted.Load() != before; got == tc.refused || (err != nil) != tc.refused {
						t.Fatalf("the server deleted = %v with error %v, want refused = %v", got, err, tc.refused)
					}
				})
			}
		})
	}
}

// jsonType names the type of a JSON value as a schema does.
func jsonType(raw json.RawMessage) string {
	switch raw[0] {
	case '"':
		return "string"
	case '{':
		return "object"
	case '[':
		return "array"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	default:
		return "number"
	}
}

// TestTimeSeriesDelete_MCPRequestFitsTheSchema: every argument the client
// writes to the wire is one the server's tool advertises, with the type it
// advertises, and a bound keeps each nanosecond although a float64 cannot.
func TestTimeSeriesDelete_MCPRequestFitsTheSchema(t *testing.T) {
	const tool = "qrdb_ts_delete_series"
	advertised := mcpapi.NewServer(boundsKV{}, boundsAdmin{}, "127.0.0.1:0", mcpapi.WithTimeSeries(tsStoreService(t))).
		MCPServer().GetTool(tool)
	if advertised == nil {
		t.Fatalf("the server has no tool %s", tool)
	}

	var wire json.RawMessage
	srv := mcpserver.NewMCPServer("recorder", "1")
	srv.AddTool(advertised.Tool, func(_ context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		wire = slices.Clone(req.Params.RawArguments)
		return mcp.NewToolResultText("ok"), nil
	})
	hs := httptest.NewServer(mcpserver.NewStreamableHTTPServer(srv))
	t.Cleanup(hs.Close)
	client, err := mcptransport.New(transport.WithAddress(hs.URL + "/mcp"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	for _, tc := range []struct{ start, end int64 }{
		{start: 1700000000000000001, end: math.MaxInt64},
		{start: math.MinInt64, end: -1700000000000000001},
		{start: 0, end: 0},
	} {
		wire = nil
		if _, err := client.TSDeleteSeries(context.Background(), &transport.TSDeleteRequest{
			Metric: "m", Tags: []transport.TSTag{{Key: "host", Value: "a"}}, StartNs: &tc.start, EndNs: &tc.end,
		}); err != nil {
			t.Fatalf("TSDeleteSeries: %v", err)
		}
		var args map[string]json.RawMessage
		if err := json.Unmarshal(wire, &args); err != nil {
			t.Fatalf("arguments %q: %v", wire, err)
		}
		for name, raw := range args {
			property, ok := advertised.Tool.InputSchema.Properties[name].(map[string]any)
			if !ok {
				t.Errorf("the tool does not advertise the argument %q", name)
				continue
			}
			if got := jsonType(raw); got != property["type"] {
				t.Errorf("argument %s is the %s %s, the tool advertises a %v", name, got, raw, property["type"])
			}
		}
		for name, want := range map[string]int64{"start": tc.start, "end": tc.end} {
			if got := strings.Trim(string(args[name]), `"`); got != strconv.FormatInt(want, 10) {
				t.Errorf("%s = %s, want %d", name, got, want)
			}
		}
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
