# Go SDK

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> The Go client module: install, client construction, transports, packages.

`sdk.Client` offers one API over every transport. A program picks a transport,
wraps it in a client and calls the same methods whether QRDB runs in another
process or inside the program itself.

## Module

| | |
|---|---|
| Module path | `github.com/jeremyhahn/go-qrdb/sdk/go` |
| Package name | `sdk` |
| Go version | 1.27.5 |
| Release tag | `sdk/go/vX.Y.Z`, released together with the root module's `vX.Y.Z` |

```sh
go get github.com/jeremyhahn/go-qrdb/sdk/go@vX.Y.Z
```

## Client

```go
func NewClient(t transport.Transport) (*Client, error)
```

`NewClient` refuses a nil transport with `*sdk.NilTransportError`. It opens
nothing: call `Connect` before the first request and `Close` when done.

| Method | Behaviour |
|---|---|
| `Connect(ctx) error` | Opens the transport. |
| `Healthy(ctx) bool` | Reports whether the server answers its health check. |
| `Close() error` | Closes the client and its transport. |

Health needs no credential, so `Connect` succeeds without one. The first call
that needs an identity is the one refused.

### Services

Each accessor returns the client of one service.

| Area | Accessors |
|---|---|
| Data | `KV`, `KVStore`, `MVCC`, `Batch`, `Transaction`, `Index`, `Collections`, `Watch`, `Vlog`, `SQL`, `TimeSeries`, `Vector`, `Embedding`, `RAG` |
| Coordination | `Lock`, `Lease`, `Coordination` |
| Identity | `Users`, `Groups`, `Roles`, `Permissions`, `RBAC`, `ABACPolicies`, `Credentials`, `CredentialLifecycle`, `Login`, `Sessions`, `Factors`, `AuthFactors`, `UserAuthFactors`, `Invitations` |
| Keys | `Barrier`, `SealStore`, `Ceremony`, `DEK`, `Certs` |
| Operations | `Admin`, `Cluster`, `Rebalance`, `Database`, `Tenants`, `VolumePools`, `Backup`, `Audit` |

- `Coordination` and `CredentialLifecycle` also return an error.
- `RAG` needs the build tag `qrdb_vector`. `Embedding` needs no tag. It returns
  nil when the transport does not provide the service.
- `SQL()` is never nil. On a transport without SQL its `Query` fails with
  `*transport.NotImplementedError`.
- `Audit`, `RBAC` and `UserAuthFactors` return nil when the transport does not
  provide the service.

### Scope

| Method | Result |
|---|---|
| `DatabaseScoped(name) (*Client, error)` | A client bound to one database. `""` and `"system"` return the receiver. A transport that cannot scope gives `*transport.DatabaseScopeUnsupportedError`. |
| `WithTenant(id) (transport.KVClient, error)` | A key-value client that prefixes every key with the tenant. |

### Key-value calls

| Method | Result |
|---|---|
| `Put(ctx, key, value, ...transport.WriteOption)` | `error` |
| `Get(ctx, key, ...transport.ReadOption)` | `[]byte, error` |
| `Delete(ctx, key, ...transport.WriteOption)` | `error` |
| `List(ctx, prefix, ...transport.ReadOption)` | `[]string, error` |

Read options are `transport.WithConsistency`, `transport.WithAllowStale` and
`transport.WithReadTimeout`. The write option is `transport.WithWriteMode`.

`transport.WithCoalescing(inner, ...)` wraps a transport and batches concurrent
calls; `transport.WithBatchWindow` and `transport.WithMaxBatchSize` tune it.

## Transports

The network transports share one constructor form:

```go
func New(opts ...transport.Option) (*Transport, error)
```

A bad setting returns `*transport.ConfigError`.

| Option | Effect |
|---|---|
| `transport.WithAddress(addr)` | Server address, in the form the table below gives. |
| `transport.WithTLS(cert, key, ca)` | TLS from PEM files. The CA is required. The certificate and key go together; leave both empty to present none. |
| `transport.WithMTLS(cert, key, ca)` | The same settings as `WithTLS`, named for the client-certificate case. |
| `transport.WithTLSConfig(cfg)` | A ready `*tls.Config`; it replaces the files. |
| `transport.WithTimeout(d)` | Request timeout. The default is 30 seconds. |

| Package | Address | Default server port or path |
|---|---|---|
| `transport/rest` | URL | 63002 |
| `transport/grpc` | `host:port` | 63003 |
| `transport/quic` | `host:port` | 63004 |
| `transport/mcp` | URL ending in `/mcp` | 63005 |
| `transport/unix` | socket path | `/var/run/qrdbd/qrdbd.sock` |
| `transport/embedded` | none, in-process | none |

The examples below use these imports, plus the transport's own package:

```go
import (
	"context"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)
```

### REST

`Connect` accepts a sealed server, so that it can be unsealed through the
client.

```go
func dialREST(ctx context.Context) (*sdk.Client, error) {
	t, err := rest.New(
		transport.WithAddress("https://localhost:63002"),
		transport.WithMTLS("client.crt", "client.key", "ca.crt"),
	)
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		return nil, err
	}
	return client, client.Connect(ctx)
}
```

### gRPC

Without a TLS option the connection is plaintext, which is for development
only.

```go
func dialGRPC(ctx context.Context) (*sdk.Client, error) {
	t, err := grpc.New(
		transport.WithAddress("localhost:63003"),
		transport.WithMTLS("client.crt", "client.key", "ca.crt"),
	)
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		return nil, err
	}
	return client, client.Connect(ctx)
}
```

### QUIC

QUIC always uses TLS.

```go
func dialQUIC(ctx context.Context) (*sdk.Client, error) {
	t, err := quic.New(
		transport.WithAddress("localhost:63004"),
		transport.WithMTLS("client.crt", "client.key", "ca.crt"),
	)
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		return nil, err
	}
	return client, client.Connect(ctx)
}
```

### MCP

`mcp.NewInProcess(server)` reaches an MCP server in the same process instead.

```go
func dialMCP(ctx context.Context) (*sdk.Client, error) {
	t, err := mcp.New(
		transport.WithAddress("https://localhost:63005/mcp"),
		transport.WithMTLS("client.crt", "client.key", "ca.crt"),
	)
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		return nil, err
	}
	return client, client.Connect(ctx)
}
```

### Unix socket

```go
func dialUnix(ctx context.Context) (*sdk.Client, error) {
	t, err := unix.New(
		transport.WithAddress("/var/run/qrdbd/qrdbd.sock"),
		transport.WithMTLS("client.crt", "client.key", "ca.crt"),
	)
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClient(t)
	if err != nil {
		return nil, err
	}
	return client, client.Connect(ctx)
}
```

### Embedded

The embedded transport calls the services of a node in the same process. Calls
through it are authorized like network calls: name a service principal, grant
it the permissions it uses, and take the context from `ServiceContext`.

```go
func runEmbedded(ctx context.Context, dataDir string) (err error) {
	const principal = "example"
	sdk.RegisterPermissionRoleGrant(principal, "kv:put", "kv:get")

	cfg := config.DefaultConfig()
	cfg.Raft.DataDir = dataDir
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false

	n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithServicePrincipal(principal))
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := n.Close(); err == nil {
			err = closeErr
		}
	}()
	if ctx, err = n.ServiceContext(ctx); err != nil {
		return err
	}
	return n.Client().KV().Put(ctx, "greeting", []byte("hello"))
}
```

`config` is `github.com/jeremyhahn/go-qrdb/pkg/config` and `node` is
`github.com/jeremyhahn/go-qrdb/sdk/go/node`.

Other ways to run in-process:

| Constructor | Use |
|---|---|
| `node.NewClusteredNode` | A Raft member in the same process. |
| `standalone.NewServer(ctx, *standalone.ServerConfig)` | A single server without a node configuration file. `Server.Client()` returns its client; `Server.Shutdown(ctx)` stops it. |
| `embedded.New(kvSvc, adminSvc, opts...)` | A transport over services the program built itself. A nil service gives `*embedded.NilServiceError`. |

`standalone.ServerConfig.Backend` takes `sdk.BackendPebble` (the default),
`sdk.BackendFile` or `sdk.BackendMemory`. The first two need `DataDir`. With no
`Barrier` the data is stored unencrypted.

## Entities

`sdk.NewDAO` stores Go structs over a key-value store and its indexes. The
store comes from `sdk.NewKVStoreAdapter(client.KV(), client.Index())`.
[`examples/leanstandalone`](examples/leanstandalone/main.go) is a complete
program.

`sdk.NewDAOTransactional` and `sdk.NewDAOUnitOfWork` add transactions, and
`sdk.NewDatabaseDAO` works on one database.

## database/sql

Build with the tag `qrdb_sql` and import the driver for its side effect. It
registers the name `qrdb`.

```go
import (
	"database/sql"

	_ "github.com/jeremyhahn/go-qrdb/sdk/go/driver/node"
)

func openSQL() (*sql.DB, error) {
	return sql.Open("qrdb", "node://memory?database=mydb")
}
```

| Scheme | Import | Reaches |
|---|---|---|
| `rest://host:port/db?ca=&cert=&key=` | `sdk/go/driver` | A server over REST. |
| `grpc://host:port/db?ca=&cert=&key=` | `sdk/go/driver` | A server over gRPC. |
| `embedded://memory?database=mydb`, `embedded:///path?backend=pebble&database=mydb` | `sdk/go/driver` | In-process key-value storage. It has no table catalog, so `CREATE TABLE` fails. |
| `node://memory?database=mydb`, `node:///path?backend=pebble&database=mydb` | `sdk/go/driver/node` | A complete in-process node, tables included. |

## GORM

Package `sdk/go/gorm`, tag `qrdb_sql`. `Open(dsn)` returns GORM's own MySQL
dialector over an in-process scheme. Use `node://`: `embedded://` is accepted
but holds only keys and values, so `AutoMigrate` fails on it. A `rest://` or
`grpc://` DSN gives `*UnsupportedTransportError`, and an unregistered scheme
gives `*UnsupportedSchemeError`. To reach a running server, use
`gorm.io/driver/mysql` against its MySQL port.

The [conformance suite](gorm/conformance/README.md) runs GORM's upstream tests
against QRDB.

## Packages

Paths are relative to the module. Transports, `driver`, `gorm`, `node` and
`standalone` are described above.

| Package | Entry points |
|---|---|
| `authfactor` | `New` |
| `backend` | `NewLocalBackend`, `NewSimpleStateMachine` |
| `cluster` | `NewDiscoveryManager`, `BuildDiscovery`, `ParsePeers`, `BootstrapShard` |
| `clusterenroll` | `Resolve`, `Join`, `MintJoinToken`, `StartJoinServer` |
| `clustertls` | `GenerateCA`, `GenerateNodeCert`, `LoadFromDir`, `PersistMaterial` |
| `credentials` | `WithTenantBarriers`, an option of `sdk.NewCredentialService` |
| `proto/qrdb/v1` | Generated protobuf messages |
| `secret` | `NewConfigProcessor`, `NewResolverRegistry`, `NewCredentialResolver` |
| `secure` | `NewBuffer`, `NewSecret`, `HardenProcess`, `WipeAll` |
| `server` | `NewServiceKVStore`, `NewMCPServer`, `NewAuthMiddleware`, `NewSealedWindowHandler` |
| `sqlitevfs` | `NewBackend`, `NewWriterLock`, `NewStore`, `Register` |
| `statemachine` | `NewKVStateMachine`, `NewStandardBackend`, `NewDiskBackend` |
| `storage` | `NewPebbleStorage`, `NewFileStorage`, `NewMemoryStorage`, `NewObjStoreStorage` |
| `timeseries` | `NewTimeSeriesStorage` |
| `vector` | `NewPebbleVectorStorage`, `NewFlatIndex`, `NewHNSWIndexImpl`, `NewIVFIndex` |
| `transport/mcp/mcphttp` | `New` |
| `transport/policywire` | `Encode`, `Decode` |
| `transport/vlogwire` | `Create`, `Get`, `HeadOf`, `Key`, `List` |
| `transport/closedidletest` | `New`, for tests |
| `testutil/mvcchost` | `New`, for tests |
| `testutil/qrdbdharness` | `BuildBinary`, `StartReady`, `NewCA`, for tests |
| `testutil/raftharness` | `NewCluster`, for tests |

The exported surface is recorded in
[`exported_api.golden`](internal/apisurface/testdata/exported_api.golden),
under the build tags `qrdb_sql` and `qrdb_vector`.
