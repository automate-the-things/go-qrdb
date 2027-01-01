# Unified API Server — Module Author Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

A module adds your own service to a node that your Go program embeds. You write
one protobuf service and one Go type. The node serves the service on gRPC, the
Unix socket, REST, QUIC and MCP, and authenticates and authorizes every call
with the same rules as its own operations.

This page is for the developer who writes the module. For why the seam is built
this way, see [architecture.md](architecture.md#the-servicemodule-seam). For the
full contract, see [engineering.md](engineering.md#servicemodule).

## Prerequisites

- A Go program that embeds a node ([../run-modes/user.md](../run-modes/user.md#embed-qrdb-in-a-go-program)).
- `protoc` with the `protoc-gen-go` and `protoc-gen-go-grpc` plugins.
- `google/api/annotations.proto` and `google/api/http.proto`, if you want to
  choose your REST paths.
- A TLS certificate for the node. The network transports do not serve plaintext.

## One descriptor

The protobuf service is the only declaration. Each method states its permission
once, in the `(qrdb.v1.permission)` option, and every transport reads it there.
There is no second list of routes, tools or permissions to maintain.

| You write | The node derives |
|---|---|
| the method | gRPC and Unix socket method, QUIC frame method |
| a unary method | also a REST route and an MCP tool |
| `(qrdb.v1.permission)` | the permission check on every transport |
| `(google.api.http)`, optional | the REST method, path and body |

The only hooks most modules need are `Name` and `RegisterGRPC`. Embed
`sdkserver.BaseModule` for no-op versions of the rest. `BaseModule` leaves out
`Name` on purpose, so the compiler makes you supply one.

## A complete example

The example stores widgets in memory, separately for each tenant.

### 1. The service

`widgets/v1/widgets.proto`:

```proto
syntax = "proto3";

package widgets.v1;

option go_package = "example.com/widgets/widgetsv1;widgetsv1";

import "google/api/annotations.proto";
import "qrdb/v1/permission.proto";

service WidgetService {
  // Annotated: PUT /v1/widgets/{name}
  rpc PutWidget(PutWidgetRequest) returns (Widget) {
    option (qrdb.v1.permission) = "widget:put";
    option (google.api.http) = {
      put: "/v1/widgets/{name}"
      body: "*"
    };
  }

  // Not annotated: POST /widgets.v1.WidgetService/GetWidget
  rpc GetWidget(GetWidgetRequest) returns (Widget) {
    option (qrdb.v1.permission) = "widget:get";
  }

  // Server streaming: gRPC, Unix socket and QUIC only
  rpc ExportWidgets(ExportWidgetsRequest) returns (stream Widget) {
    option (qrdb.v1.permission) = "widget:get";
  }
}

message Widget {
  string name = 1;
  string serial_number = 2;
}

message PutWidgetRequest {
  string name = 1;
  string serial_number = 2;
}

message GetWidgetRequest {
  string name = 1;
}

message ExportWidgetsRequest {}
```

`qrdb/v1/permission.proto` ships in the `proto/` directory of the
`github.com/jeremyhahn/go-qrdb/sdk/go` module. Put that directory on the
include path. Here `third_party` holds the two `google/api` files:

```bash
QRDB_SDK=$(go list -m -f '{{.Dir}}' github.com/jeremyhahn/go-qrdb/sdk/go)

protoc -I . -I third_party -I "$QRDB_SDK/proto" \
  --go_out=. --go_opt=module=example.com/widgets \
  --go-grpc_out=. --go-grpc_opt=module=example.com/widgets \
  widgets/v1/widgets.proto
```

### 2. The module

```go
package widgets

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"example.com/widgets/widgetsv1"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

const (
	permPut sdk.Permission = "widget:put"
	permGet sdk.Permission = "widget:get"
)

// RegisterPermissions declares the module's permissions. Call it before the
// node is built.
func RegisterPermissions() {
	sdk.RegisterPermissions(permPut, permGet)
	sdk.RegisterPermissionScope(sdk.PermissionScopeSelf, permPut, permGet)
	sdk.RegisterPermissionRoleGrant(sdk.PermissionRoleAdmin, permPut, permGet)
	sdk.RegisterPermissionRoleGrant(sdk.PermissionRoleUser, permGet)
}

// Module serves WidgetService.
type Module struct {
	sdkserver.BaseModule
	svc *service
}

var _ sdkserver.ServiceModule = (*Module)(nil)

func New() *Module {
	return &Module{svc: &service{widgets: map[key]string{}}}
}

func (*Module) Name() string { return "widgets" }

// RegisterGRPC only registers: the node calls it once per transport.
func (m *Module) RegisterGRPC(reg grpc.ServiceRegistrar) {
	widgetsv1.RegisterWidgetServiceServer(reg, m.svc)
}

type key struct{ tenant, name string }

type service struct {
	widgetsv1.UnimplementedWidgetServiceServer

	mu      sync.RWMutex
	widgets map[key]string
}

// tenantOf returns the caller's tenant. The identity is nil only when the
// node runs with authentication disabled.
func tenantOf(ctx context.Context) string {
	if id := sdk.IdentityFromContext(ctx); id != nil {
		return id.TenantID
	}
	return ""
}

func (s *service) PutWidget(ctx context.Context, req *widgetsv1.PutWidgetRequest) (*widgetsv1.Widget, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.widgets[key{tenantOf(ctx), req.GetName()}] = req.GetSerialNumber()
	return &widgetsv1.Widget{Name: req.GetName(), SerialNumber: req.GetSerialNumber()}, nil
}

func (s *service) GetWidget(ctx context.Context, req *widgetsv1.GetWidgetRequest) (*widgetsv1.Widget, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	serial, ok := s.widgets[key{tenantOf(ctx), req.GetName()}]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "widget %q not found", req.GetName())
	}
	return &widgetsv1.Widget{Name: req.GetName(), SerialNumber: serial}, nil
}

func (s *service) ExportWidgets(_ *widgetsv1.ExportWidgetsRequest, stream widgetsv1.WidgetService_ExportWidgetsServer) error {
	tenant := tenantOf(stream.Context())

	s.mu.RLock()
	var out []*widgetsv1.Widget
	for k, serial := range s.widgets {
		if k.tenant == tenant {
			out = append(out, &widgetsv1.Widget{Name: k.name, SerialNumber: serial})
		}
	}
	s.mu.RUnlock()

	for _, w := range out {
		if err := stream.Send(w); err != nil {
			return err
		}
	}
	return nil
}
```

### 3. The node

`run` takes the node's TLS configuration. For client certificates, set
`ClientCAs`, and set `ClientAuth` to `tls.VerifyClientCertIfGiven` so that
public endpoints stay reachable without one.

```go
package main

import (
	"context"
	"crypto/tls"

	"example.com/widgets"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

func run(ctx context.Context, tlsConfig *tls.Config) error {
	widgets.RegisterPermissions()

	cfg := qrdbconfig.DefaultConfig() // REST and gRPC are on
	cfg.Raft.DataDir = "./data"
	cfg.Protocols.QUIC = true
	cfg.Protocols.MCP = true
	cfg.Protocols.Unix = true
	cfg.Unix.SocketPath = "./qrdb.sock"

	n, err := node.NewStandaloneNode(ctx, cfg, []sdkserver.ServerOption{
		sdkserver.WithServerTLS(tlsConfig),
		sdkserver.WithModule(widgets.New()),
	})
	if err != nil {
		return err
	}
	defer n.Close()

	<-ctx.Done()
	return nil
}
```

`node.NewClusteredNode` takes the same server options. The example's map lives
in one process: it is lost at restart, and each node of a cluster has its own.

### 4. Call it

The caller needs an account whose role holds the permission; see
[../identity-rbac/user.md](../identity-rbac/user.md).

```bash
curl --cacert ca.pem --cert client.pem --key client-key.pem \
     -X PUT -d '{"serial_number":"A-100"}' \
     https://db.example.com:63002/v1/widgets/left
# {"name":"left","serial_number":"A-100"}

curl --cacert ca.pem --cert client.pem --key client-key.pem \
     -d '{"name":"left"}' \
     https://db.example.com:63002/widgets.v1.WidgetService/GetWidget
```

| Transport | `PutWidget` | `ExportWidgets` |
|---|---|---|
| gRPC, Unix socket | `/widgets.v1.WidgetService/PutWidget` | `/widgets.v1.WidgetService/ExportWidgets` |
| REST | `PUT /v1/widgets/{name}` | — |
| QUIC | method `/widgets.v1.WidgetService/PutWidget` | method `/widgets.v1.WidgetService/ExportWidgets` |
| MCP | tool `widgets_v1_WidgetService_PutWidget` | — |

## Permissions

A permission is a `resource:action` string. For each permission your module
adds, make these calls before you build the node:

| Call (`sdk/go`) | Needed | If you leave it out |
|---|---|---|
| `RegisterPermissions` | yes | the permission is missing from the registry |
| `RegisterPermissionScope` | yes | every call is refused: there is no default scope |
| `RegisterPermissionRoleGrant` | usually | only a custom role can hold it |
| `RegisterPermissionDuty` | only for the Security Officer role or a cryptographic operation | granting it to the Security Officer panics |

The scopes are `PermissionScopeSelf` (the caller's own tenant; system-tenant
callers may reach others), `PermissionScopeCross` (system-tenant callers only)
and `PermissionScopeTenantOnly` (never the system tenant). You can also use a
permission that qrdb already defines, such as `kv:get`, with no registration.

The value `identity:gated` admits any authenticated caller. Your handler must
then do its own authorization.

**Public methods.** To serve a method without credentials, name it in
`PublicGRPCMethods() []string`, as `/package.Service/Method`. This covers gRPC,
the Unix socket, REST and QUIC. It does not open the MCP tool: name the tool in
`PublicMCPTools() []string`. A public tool may not carry a permission other than
`identity:public`. A method gets that value when it has no permission option and
`PublicGRPCMethods` names it.

**A tenant named in the request.** The permission check covers the caller's own
tenant only. If a method acts on a tenant that the request names, implement
`SetTenantTargetAuthorizer` and call `AuthorizeTenantTarget(ctx, tenantID, perm)`
in the handler. The node calls the setter once, before any `Register` hook. It
passes `nil` when authentication is disabled; admit the call in that case.

## What each transport derives

### gRPC and the Unix socket

Both serve the service you register, with all four kinds of RPC. When gRPC-Web
is enabled, your service is under `/grpc-web/` too.

### REST

Every unary method gets a route. Streaming methods get none.

**Default route.** A method with no `google.api.http` rule is
`POST /<package.Service>/<Method>`. The body is the whole request as JSON.

**Annotated routes.** A rule gives one route, plus one for each
`additional_bindings` entry. A path is made of literal segments, `{field}`
(or `{field=*}`), and an optional final `:verb`. A path variable may be a dotted
path to a scalar field. Fields that neither the path nor the body carries are
query parameters.

**Field names:**

| Place | Name to use |
|---|---|
| path variable, query parameter, JSON request body | `serial_number` or `serialNumber` |
| `body` and `response_body` in the rule | the proto name, `serial_number` |
| JSON response | always the proto name, `serial_number` |

A field that holds its default value is left out of a JSON response. With
`response_body`, the selected field is always written. 64-bit integers are JSON
strings and `bytes` are base64.

A malformed request is 400: an unknown query parameter, a value given twice for a
field that is not `repeated`, any query parameter when the rule has `body: "*"`
or no annotation, a body where the rule has none, or a field given in both the
path and the body. A body over the size limit is 413.

**Your own route.** `RegisterHTTP` can register a handler with
`Handle(method, pattern, perm, handler)`, `HandlePublic` or `HandleOptional`.
If it has the same method and path as a derived route, yours replaces that one
route. All other derived routes stay.

### QUIC

The frame's method is the full gRPC method name, and its payload is the protobuf
request.

- **Unary:** one response frame.
- **Server streaming:** one `OK` frame for each message, in send order, on the
  request's stream. The end of the stream means success. One error frame, or
  a reset of the stream, means failure. The handler's context is cancelled when
  the client leaves or the server stops. Headers and trailers are dropped.
- **Client streaming and bidirectional:** not served. The node logs a warning.

You do not need `RegisterQUIC`. It is only for a method that `RegisterGRPC` does
not register.

### MCP

Every unary method gets a tool. The tool name is the full method name without
the first `/`, with each `/` and `.` changed to `_`. The input schema comes from
the request message, uses the lowerCamelCase JSON names, and accepts no other
properties. 64-bit integers are decimal strings and `bytes` are base64. The
result is the response message as JSON, with the same names.

`tools/list` shows a caller only the tools that the caller may use. A streaming
method gets no tool, and the node logs a warning.

A tool that you add by hand in `RegisterMCP` carries no permission. A node with
authentication on refuses it to everyone unless `PublicMCPTools` names it.
Declare a unary method instead.

### Errors

Return a gRPC status from the handler. Each transport translates it to its own
code; see [Common status mapping](api.md#common-status-mapping). On REST, a
`RetryInfo` detail becomes a `Retry-After` header.

## Lifecycle

1. `RegisterGRPC` is called several times: once per transport, and again when
   rate-limit method rules are checked. Only register in it. Do not open files
   or start goroutines.
2. `Start` runs after every transport is serving, in the order you passed the
   modules. **A request can reach your handler before `Start` returns.** Make
   handlers safe before then, or return `codes.Unavailable`.
3. An error from `Start` stops the node. The constructor returns
   `node: failed to start server: server: module "widgets" failed to start: ...`.
4. `Stop` runs after the transports stop, last module first. Its error is
   logged. When a `Start` fails, `Stop` runs on every module, including those
   that never started, and before the transports stop. `Stop` must be safe then.

A module that stores data in the node uses `n.Client()`, which exists only after
the constructor returns. Hand it to the module then, and refuse calls until it
is set.

## What a module may not do

The node checks each module while it is built. Most refusals are **panics**, and
the server does not recover them: they are programming errors, and you see them
the first time you start the program. MCP and QUIC checks run only when that
transport is enabled, so test with every transport you intend to serve.

| Refused | Result |
|---|---|
| Two modules with one name | panic: `server: duplicate ServiceModule name "..."` |
| A method with no permission that is not in `PublicGRPCMethods` | REST: panic `*rest.ModuleMethodDescriptorError`; MCP and QUIC: panic; gRPC and Unix socket: no refusal at start, every call is denied |
| A service whose generated Go code is not linked in | panic on REST (`*rest.ModuleHTTPRuleError`) and MCP |
| A malformed name in `PublicGRPCMethods` | start error |
| An unsupported `google.api.http` rule (below) | panic `*rest.ModuleHTTPRuleError` |
| A derived route that overlaps a built-in route or a pre-authentication path, or is the same as another module's route | panic `*rest.ModuleHTTPRuleError` |
| A route you register that a built-in or another module owns | panic `RESTRouteCollisionError`; parameter names do not make paths different |
| A route put on the router without `Handle`, `HandlePublic` or `HandleOptional` | panic: `rest: DEFAULT-DENY startup assertion failed: ...` |
| `Mount`, `Route`, `NotFound`, `MethodNotAllowed` or `Use` on the router | panic `ModuleUnsupportedRouterMethodError` |
| A route registered after `RegisterHTTP` returns | panic `ModuleRegistrationClosedError` |
| An MCP tool name that is already in use | panic: `... tool name "..." is already registered` |
| A public MCP tool with a permission other than `identity:public` | start error `*middleware.PublicMCPToolRefusedError` |
| A name in `PublicMCPTools` that no tool has | start error `*mcp.UnknownPublicToolError` |
| A QUIC method name over 256 bytes | panic |
| On QUIC, a public method that has a Security Officer permission | panic |
| On QUIC, a method with a Security Officer permission that requires the PIN, whose request has no string `so_pin` field | panic |
| A rate-limit method rule that names a module method | start error `*ratelimit.UnenforcedMethodRuleError` |

The type names without a package are exported by `sdk/go/server`.

These `google.api.http` forms are refused:

- `**`, a bare `*` segment, or a variable over more than one segment, such as
  `{name=shelves/*}`
- `additional_bindings` inside `additional_bindings`
- a path that does not start with `/` or has an empty segment
- a path variable that is unknown, repeated, or not a single scalar field
- two members of one `oneof` in one path
- a `body` on `GET` or `DELETE`
- a `body` or `response_body` field that does not exist, or a `body` field that
  is also in the path
- a method other than GET, HEAD, POST, PUT, PATCH, DELETE, CONNECT, OPTIONS or
  TRACE

Keep your routes under a prefix of your own, such as `/v1/widgets/`. An unknown
path below a module's prefix is refused; it does not fall through to the web UI.

A module also cannot decide what a caller may do. A module that has its own
credentials can implement `ModuleAuthFallback` to say who the caller is. The
caller's roles still come from the node's store. See
[architecture.md](architecture.md#moduleauthfallback--the-important-one).

## Not served yet

| Not served | What to do |
|---|---|
| Module methods on the embedded transport (`Node.Client()`) | call your service's Go methods directly; no authentication or permission check runs on such a call |
| Streaming methods on REST | use gRPC, gRPC-Web or, for server streaming, QUIC |
| Streaming methods on MCP | offer a unary method that returns pages |
| Client streaming and bidirectional methods on QUIC | use gRPC or the Unix socket |
| `**` and multi-segment path variables on REST | use single-segment variables, or register the route in `RegisterHTTP` |
| Rate-limit rules that name a module method | the node refuses to start with one; remove the rule |
| Leaving one method out of one transport | no option exists; disable the transport, or do not declare the method |
| Proto field names in MCP results | read the lowerCamelCase names |
