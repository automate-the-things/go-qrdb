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

//go:build !integration

package node

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

// The token the host's bearer authenticator accepts, and the account it
// names. The account's permitted-method policy is WebAuthn only: the host
// minted the token after a WebAuthn ceremony, so the token carries no method
// the chain could compare, and the authenticator declares that.
const hostBearerToken = "Bearer host-issued-token"

// hostTokenAuthenticator is an embedder's bearer validator in the shape
// go-quicbaas and go-xkms register, written against the SDK alone: it reads
// the credential carrier every transport fills (sdk.HTTPAuthorizationFromContext),
// declines with sdk.ErrUnauthenticated, and declares its method unobservable
// through sdk.UnobservableMethodAuthenticator. No pkg/auth import is needed.
type hostTokenAuthenticator struct{}

var _ sdk.UnobservableMethodAuthenticator = hostTokenAuthenticator{}

func (hostTokenAuthenticator) Authenticate(ctx context.Context) (*sdk.Identity, error) {
	if sdk.HTTPAuthorizationFromContext(ctx) != hostBearerToken {
		return nil, sdk.ErrUnauthenticated
	}
	return &sdk.Identity{Subject: hostBearerSubject, TenantID: sdk.SystemTenantID}, nil
}

func (hostTokenAuthenticator) Name() string { return "host-bearer" }

func (hostTokenAuthenticator) MethodUnobservable() bool { return true }

// bearer is a credential carrying only an Authorization value.
func bearer(authorization string) callerCredential {
	return callerCredential{authorization: authorization}
}

// bearerTransport is one transport's way of making an admin:status call with
// a caller credential. It returns nil when the call was admitted, and the
// transport's refusal otherwise.
type bearerTransport struct {
	name      string
	configure func(t *testing.T, cfg *qrdbconfig.Config)
	call      func(ctx context.Context, n *Node, ca *qrdbdharness.CA, cred callerCredential) error
	// unauthenticated reports whether err is the transport's
	// "unauthenticated" answer, as opposed to any other failure.
	unauthenticated func(err error) bool
}

// TestWithAuthenticators_BearerAuthenticatesOnEveryNetworkTransport: an
// SDK-only authenticator registered with WithAuthenticators reads the caller's
// Authorization value on REST, gRPC, Unix and MCP alike, so a bearer-only
// caller (no client certificate) is admitted on each, and a missing or wrong
// token is refused as unauthenticated on each. The account's method policy
// excludes the bearer, so admission also proves the authenticator's
// unobservable declaration is honoured on every transport.
//
// QUIC is not in the table: its request frame carries no credential field, so
// a bearer has nowhere to travel on that transport.
//
// It holds in every chain position: a bearer-only caller presents nothing mTLS
// could accept, so the bearer decides wherever it sits.
func TestWithAuthenticators_BearerAuthenticatesOnEveryNetworkTransport(t *testing.T) {
	for _, pos := range []sdk.ChainPosition{sdk.ChainBeforeMTLS, sdk.ChainAfterMTLS, sdk.ChainReplaceMTLS} {
		for _, bt := range bearerTransports() {
			t.Run(pos.String()+"/"+bt.name, func(t *testing.T) {
				n, ca := newBearerNode(t, bt.configure, WithAuthenticators(pos, hostTokenAuthenticator{}))
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()

				require.NoError(t, bt.call(ctx, n, ca, bearer(hostBearerToken)), "a valid bearer was refused")

				for _, refused := range []struct{ name, authorization string }{
					{"no credential", ""},
					{"wrong token", "Bearer forged"},
					{"right token, wrong scheme", strings.Replace(hostBearerToken, "Bearer", "Basic", 1)},
				} {
					err := bt.call(ctx, n, ca, bearer(refused.authorization))
					require.Error(t, err, "%s was admitted", refused.name)
					require.True(t, bt.unauthenticated(err), "%s: refusal is not unauthenticated: %v", refused.name, err)
				}
			})
		}
	}
}

func bearerTransports() []bearerTransport {
	grpcUnauthenticated := func(err error) bool { return status.Code(err) == codes.Unauthenticated }
	grpcStatus := func(target string) func(context.Context, *Node, *qrdbdharness.CA, callerCredential) error {
		return func(ctx context.Context, n *Node, ca *qrdbdharness.CA, cred callerCredential) error {
			addr := n.Server().GRPCAddr()
			if target == "unix" {
				addr = "unix://" + n.Server().UnixAddr()
			}
			creds := credentials.NewTLS(cred.clientTLS(ca))
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
			if err != nil {
				return err
			}
			defer func() { _ = conn.Close() }()
			if cred.authorization != "" {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", cred.authorization)
			}
			_, err = pb.NewQRDBServiceClient(conn).Status(ctx, &emptypb.Empty{})
			return err
		}
	}
	return []bearerTransport{
		{
			name: "rest",
			configure: func(t *testing.T, cfg *qrdbconfig.Config) {
				cfg.Protocols.REST = true
				cfg.Server.AdminPort = freeTCPPort(t)
			},
			call: func(ctx context.Context, n *Node, ca *qrdbdharness.CA, cred callerCredential) error {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+n.Server().RESTAddr()+"/status", nil)
				if err != nil {
					return err
				}
				if cred.authorization != "" {
					req.Header.Set("Authorization", cred.authorization)
				}
				resp, err := bearerHTTPClient(ca, cred).Do(req)
				if err != nil {
					return err
				}
				defer func() { _, _ = io.Copy(io.Discard, resp.Body); _ = resp.Body.Close() }()
				if resp.StatusCode != http.StatusOK {
					return &restStatusError{code: resp.StatusCode}
				}
				return nil
			},
			unauthenticated: func(err error) bool {
				se, ok := err.(*restStatusError)
				return ok && se.code == http.StatusUnauthorized
			},
		},
		{
			name: "grpc",
			configure: func(t *testing.T, cfg *qrdbconfig.Config) {
				cfg.Protocols.GRPC = true
				cfg.Server.GRPCPort = freeTCPPort(t)
			},
			call:            grpcStatus("grpc"),
			unauthenticated: grpcUnauthenticated,
		},
		{
			name: "unix",
			configure: func(t *testing.T, cfg *qrdbconfig.Config) {
				cfg.Protocols.Unix = true
				cfg.Unix.SocketPath = shortSocketPath(t)
			},
			call:            grpcStatus("unix"),
			unauthenticated: grpcUnauthenticated,
		},
		{
			name: "mcp",
			configure: func(t *testing.T, cfg *qrdbconfig.Config) {
				cfg.Protocols.MCP = true
				cfg.MCP.Port = freeTCPPort(t)
			},
			call: func(ctx context.Context, n *Node, ca *qrdbdharness.CA, cred callerCredential) error {
				hc := bearerHTTPClient(ca, cred)
				if cred.authorization != "" {
					hc.Transport = authorizationTransport{base: hc.Transport, authorization: cred.authorization}
				}
				c := client.NewClient(mcphttp.New("https://"+n.Server().MCPAddr()+"/mcp", hc))
				defer func() { _ = c.Close() }()
				if err := c.Start(ctx); err != nil {
					return err
				}
				init := mcp.InitializeRequest{}
				init.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
				init.Params.ClientInfo = mcp.Implementation{Name: "bearer-test", Version: "1"}
				if _, err := c.Initialize(ctx, init); err != nil {
					return err
				}
				call := mcp.CallToolRequest{}
				call.Params.Name = "qrdb_status"
				res, err := c.CallTool(ctx, call)
				if err != nil {
					return err
				}
				if res.IsError {
					return &mcpToolError{result: res}
				}
				return nil
			},
			// A 401 surfaces from mcphttp as the server's status;
			// a refusal inside the tool gate as an unauthenticated tool error.
			unauthenticated: func(err error) bool {
				msg := strings.ToLower(err.Error())
				return strings.Contains(msg, "401 unauthorized") || strings.Contains(msg, "unauthenticated")
			},
		},
	}
}

// bearerHTTPClient trusts the node's CA and presents cred's client
// certificate, if any.
func bearerHTTPClient(ca *qrdbdharness.CA, cred callerCredential) *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: cred.clientTLS(ca)}}
}

// authorizationTransport sets the caller's Authorization header on every
// MCP HTTP request it sends.
type authorizationTransport struct {
	base          http.RoundTripper
	authorization string
}

func (a authorizationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", a.authorization)
	return a.base.RoundTrip(req)
}

type restStatusError struct{ code int }

func (e *restStatusError) Error() string { return "rest: status " + http.StatusText(e.code) }

type mcpToolError struct{ result *mcp.CallToolResult }

func (e *mcpToolError) Error() string {
	for _, c := range e.result.Content {
		if tc, ok := c.(mcp.TextContent); ok {
			return "mcp tool error: " + tc.Text
		}
	}
	return "mcp tool error"
}
