//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	connectrpc "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const dpopSubject = "dpop-writer"

// dpopClaims are the claims of a DPoP proof that bind it to one request.
type dpopClaims struct {
	Method string `json:"htm"`
	URI    string `json:"htu"`
}

// dpopProof is a proof in JWS compact form. Its signature is a placeholder:
// the test is about htm and htu, so dpopAuthenticator does not check it.
func dpopProof(t *testing.T, method, uri string) string {
	t.Helper()
	payload, err := json.Marshal(dpopClaims{Method: method, URI: uri})
	if err != nil {
		t.Fatalf("encode proof: %v", err)
	}
	return "e30." + base64.RawURLEncoding.EncodeToString(payload) + ".c2ln"
}

// dpopAuthenticator admits a caller whose proof names the method and the URI
// the server carried for the request, as an embedder's RFC 9449 verifier does.
type dpopAuthenticator struct{}

var _ sdk.UnobservableMethodAuthenticator = dpopAuthenticator{}

func (dpopAuthenticator) Authenticate(ctx context.Context) (*sdk.Identity, error) {
	req, ok := sdk.DPoPRequestFromContext(ctx)
	if !ok {
		return nil, sdk.ErrUnauthenticated
	}
	parts := strings.Split(req.Proof, ".")
	if len(parts) != 3 {
		return nil, sdk.ErrUnauthenticated
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, sdk.ErrUnauthenticated
	}
	var claims dpopClaims
	if err := json.Unmarshal(payload, &claims); err != nil || claims.Method != req.Method || claims.URI != req.URI {
		return nil, sdk.ErrUnauthenticated
	}
	return &sdk.Identity{Subject: dpopSubject, TenantID: sdk.SystemTenantID}, nil
}

func (dpopAuthenticator) Name() string { return "test-dpop" }

func (dpopAuthenticator) MethodUnobservable() bool { return true }

// startDPoPNode starts an in-process node (an authenticator is a composer
// seam, so the qrdbd binary has none) with REST, gRPC and gRPC-Web, and an
// account allowed to put keys. It returns the client TLS configuration and
// the REST and gRPC addresses.
func startDPoPNode(t *testing.T) (clientTLS *tls.Config, restAddr, grpcAddr string) {
	t.Helper()
	ca := generateTestCA(t)
	serverKP := ca.issue(t, t.TempDir(), qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	serverCert, err := serverKP.TLSCertificate()
	if err != nil {
		t.Fatalf("server TLS certificate: %v", err)
	}
	ports := allocateTCPPorts(t, 2)

	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.AdminPort, cfg.Server.GRPCPort = ports[0], ports[1]
	cfg.Server.GRPCWeb.Enabled = true
	cfg.Protocols.REST, cfg.Protocols.GRPC = true, true
	cfg.Protocols.QUIC, cfg.Protocols.Unix, cfg.Protocols.MCP = false, false, false

	n, err := qrdbnode.NewStandaloneNode(context.Background(), cfg,
		[]server.ServerOption{server.WithTLS(&tls.Config{Certificates: []tls.Certificate{serverCert}, MinVersion: tls.VersionTLS13})},
		qrdbnode.WithAuthenticators(sdk.ChainBeforeMTLS, dpopAuthenticator{}))
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })

	ctx := context.Background()
	writer, err := n.Services().Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name:        "dpop-writer",
		TenantID:    sdk.SystemTenantID,
		Permissions: []permission.Permission{permission.KVPut},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if _, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true,
		Username:             dpopSubject,
		TenantID:             sdk.SystemTenantID,
		RoleIDs:              []string{writer.ID},
	}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	return &tls.Config{RootCAs: ca.Pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13},
		n.Server().RESTAddr(), n.Server().GRPCAddr()
}

// TestDPoPURI_AuthenticatorComparesHTU: on a node whose authenticator admits
// a proof only when its htu is the URI the server carried, a client that signs
// the URI it sends is admitted on REST with an encoded slash in the key and on
// gRPC-Web with its prefix. A proof for the rewritten URI is refused on both,
// and a native gRPC client is refused with the prefix.
func TestDPoPURI_AuthenticatorComparesHTU(t *testing.T) {
	clientTLS, restAddr, grpcAddr := startDPoPNode(t)
	base := "https://" + restAddr
	web := &http.Transport{TLSClientConfig: clientTLS, ForceAttemptHTTP2: true}
	t.Cleanup(web.CloseIdleConnections)
	hc := &http.Client{Transport: web, Timeout: 30 * time.Second}

	for _, tc := range []struct {
		name, path, htu string
		admitted        bool
	}{
		{name: "encoded slash", path: "/kv/a%2Fb", htu: "/kv/a%2Fb", admitted: true},
		{name: "query left out", path: "/kv/a%2Fb?ttl=0", htu: "/kv/a%2Fb", admitted: true},
		{name: "decoded slash", path: "/kv/a%2Fb", htu: "/kv/a/b"},
		{name: "another key", path: "/kv/a%2Fb", htu: "/kv/a%2Fc"},
	} {
		t.Run("REST/"+tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPut, base+tc.path, bytes.NewReader([]byte(`{"value":"dg=="}`)))
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("DPoP", dpopProof(t, http.MethodPut, base+tc.htu))
			resp, err := hc.Do(req)
			if err != nil {
				t.Fatalf("PUT %s: %v", tc.path, err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if admitted := resp.StatusCode/100 == 2; admitted != tc.admitted || (!admitted && resp.StatusCode != http.StatusUnauthorized) {
				t.Fatalf("PUT %s with htu %s = %d %s, want admitted %v and 401 otherwise", tc.path, tc.htu, resp.StatusCode, body, tc.admitted)
			}
		})
	}

	method := pb.QRDBService_Put_FullMethodName
	put := &pb.PutRequest{Key: "dpop", Value: []byte("v")}
	for _, tc := range []struct {
		name, htu string
		want      codes.Code
	}{
		{name: "with the prefix", htu: "/grpc-web" + method, want: codes.OK},
		{name: "without the prefix", htu: method, want: codes.Unauthenticated},
	} {
		t.Run("gRPC-Web/"+tc.name, func(t *testing.T) {
			client := connectrpc.NewClient(connecthttp.NewTransport(hc, base+"/grpc-web", connecthttp.WithGRPCWeb()))
			ctx, info := connectrpc.NewClientContext(context.Background())
			info.RequestHeader().Set("DPoP", dpopProof(t, http.MethodPost, base+tc.htu))
			got := codes.OK
			spec := connectrpc.Spec{StreamType: connectrpc.StreamTypeUnary, Procedure: method}
			if err := client.CallUnary(ctx, spec, put, &pb.PutResponse{}); err != nil {
				got = codes.Code(connectrpc.CodeOf(err))
			}
			if got != tc.want {
				t.Fatalf("Put with htu %s = %v, want %v", tc.htu, got, tc.want)
			}
		})
	}

	cc, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
	if err != nil {
		t.Fatalf("gRPC client: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	for _, tc := range []struct {
		name, htu string
		want      codes.Code
	}{
		{name: "without the prefix", htu: method, want: codes.OK},
		{name: "with the prefix", htu: "/grpc-web" + method, want: codes.Unauthenticated},
	} {
		t.Run("gRPC/"+tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, "dpop",
				dpopProof(t, http.MethodPost, fmt.Sprintf("https://%s%s", clientTLS.ServerName, tc.htu)))
			if _, err := pb.NewQRDBServiceClient(cc).Put(ctx, put); status.Code(err) != tc.want {
				t.Fatalf("Put with htu %s = %v, want %v", tc.htu, err, tc.want)
			}
		})
	}
}
