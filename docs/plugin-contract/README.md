# Plugin contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-25
> Conflicts with this document are defects. Fix them here first.

## Scope

What a plugin and its host agree on, tied to no language. SPEC row `plugin-contract`; the order of the work is in [plans/2779.md](../plans/2779.md). Only what this document describes is built.

## The manifest

A plugin describes itself in `plugin.yaml`. The schema is [plugin.schema.json](../../sdk/go/plugin/manifest/plugin.schema.json), a JSON Schema (draft 2020-12) shipped in the `sdk/go` module; it documents every field.

```yaml
apiVersion: plugin.v1
id: com.example.invoices
version: 1.4.0
contract: ">=1.0.0 <2.0.0"
kinds: [in-process, sandboxed]
buildTags: [plugin_invoices]
services:
  - name: com.example.invoices.v1.InvoiceService
    descriptorSet: proto/invoices.binpb
permissions: ["invoices:issue"]
requires:
  - plugin: xkms.signer
    version: ">=2.0.0"
    optional: true
```

- The document is closed: an unknown field, a repeated key or a second YAML document is refused. Another `apiVersion` is reported as such, before any field is looked at.
- The id is `<project>.<name>` for our own plugins (`qrdb`, `quicbaas`, `xkms`, `trusted_platform`) and a reversed domain plus a name for everybody else. No id starts with `ext`, `plugin`, `google` or `grpc`.
- A service's proto package is `<id>.v1` or `ext.<id>.v1`.
- No field claims a publisher. An id says what a plugin calls itself, and proves nothing about who made it.
- A version range compares by SemVer precedence: `2.0.0-alpha` is inside `<2.0.0`. Write `<2.0.0-0` to leave it out.

In Go, `manifest.Parse` and `manifest.Validate` (`sdk/go/plugin/manifest`) apply the schema and the rules between fields. A manifest of another `apiVersion` is a `*manifest.APIVersionError`; every other problem with a field is a `*manifest.FieldError` naming it, and all of them are reported at once.

## The protocol

`plugin.v1` is how a host and a plugin that runs as its own executable speak. It is [plugin.proto](../../sdk/go/proto/plugin/v1/plugin.proto), whose comments are the reference for each message, and `plugin.binpb` beside it is the same file as a descriptor set with its imports, for a language without `protoc`.

The host makes one local socket for the plugin and serves gRPC on it. It starts the plugin with the socket's path in the environment variable `PLUGIN_SOCKET`. The plugin dials it and listens on nothing, so it needs a gRPC client and no server. On the socket it finds `PluginService` and the platform's ordinary public API, which it calls under its own principal.

| Step | Plugin sends | Host sends |
|---|---|---|
| Register | `Register` on `Connect`, with its `plugin.yaml` | `Registered`, or `Refused` with a reason and the end of the stream |
| Ready | `Ready` | nothing; it may now offer calls |
| Health | one `Health` for each check | `HealthCheck` |
| Call | opens `Answer`: `Accept`, response messages, `Result` | `Call` on `Connect`, then request messages and `EndOfRequests` on `Answer` |
| Stop | `Stopped`, then closes its side | `Stop` with a grace period |

A `Call` carries the call context: the caller's principal, the tenant, the request id and the deadline. The host has authenticated and authorized the call before it offers it. Headers and trailers are not carried.

## The Go SDK

`sdk/go/plugin` runs a Go plugin on the protocol. The plugin implements `plugin.Plugin` and its main function calls `plugin.Main`:

```go
//go:embed plugin.yaml
var manifest []byte

type invoices struct{ invoicesv1.UnimplementedInvoiceServiceServer }

func (*invoices) Manifest() []byte { return manifest }

func (p *invoices) Register(h plugin.Host) error {
	invoicesv1.RegisterInvoiceServiceServer(h, p)
	return nil
}

func main() { plugin.Main(&invoices{}) }
```

- The services registered are exactly the ones the manifest names; one more or one fewer ends the plugin before it connects.
- `Host.Client` is a gRPC connection to the platform's API, for the generated clients. `OnStart`, `OnStop` and `OnHealth` add functions to the plugin's life.
- `plugin.CallInfoFromContext` gives a handler the call context. The deadline is the context's own.
- A plugin that is refused ends with a `*plugin.RefusedError`, whose reason matches `ErrManifest`, `ErrContractVersion`, `ErrDisabled`, `ErrUnmet` or `ErrRegistrationClosed`.
- `Main` returns when the host has stopped the plugin. Every other end is logged to standard error and exits with status 1.

## Testing a plugin

`plugin.TestHost` is a host for tests. It makes the socket, speaks `plugin.v1` on it, and forwards calls to the plugin's services, so it tests a plugin in any language. `plugin.ProtocolTest` takes a plugin through the whole contract:

```go
func TestPlugin(t *testing.T) {
	host, err := plugin.NewTestHost(plugin.TestHostConfig{Manifest: manifest})
	require.NoError(t, err)
	defer func() { require.NoError(t, host.Close()) }()

	cmd := exec.CommandContext(t.Context(), "./invoices")
	cmd.Env = append(os.Environ(), plugin.SocketEnv+"="+host.Socket())
	require.NoError(t, cmd.Start())

	caller := plugin.CallInfo{Principal: "alice", TenantID: "t1", RequestID: "r1"}
	client := invoicesv1.NewInvoiceServiceClient(host.Client(caller))
	require.NoError(t, plugin.ProtocolTest{Calls: func(ctx context.Context) error {
		_, err := client.GetInvoice(ctx, &invoicesv1.GetInvoiceRequest{Id: "1"})
		return err
	}}.Run(t.Context(), host))
	require.NoError(t, cmd.Wait())
}
```

| Step | The plugin passes when it |
|---|---|
| `register` | sends `Register` first, with the installed manifest, and the host's contract version is in its range |
| `ready` | sends `Ready`, once |
| `health` | answers each `HealthCheck` once, with its id and `HEALTH_STATE_SERVING` |
| `call` | ends a method it does not have with `UNIMPLEMENTED` and a call without a caller with `UNAUTHENTICATED`, and passes the test's own `Calls` |
| `stop` | finishes its calls, sends `Stopped` and closes its side of `Connect`, within the grace |

- A plugin that fails gives a `*plugin.StepError` with the step. One the host refuses fails at `register`, with the `*plugin.RefusedError` inside.
- `TestHostConfig.Platform` registers what stands for the platform's API on the same socket.
- The test host authorizes nothing and does not look at `requires`. It is not a host for production.

## A plugin with no SDK

[test/plugin/reference/python](../../test/plugin/reference/python) is a plugin in Python, for which we ship no SDK. It is written from the published files alone: it builds the messages of `plugin.v1` from `plugin.binpb` with the protobuf runtime, runs no `protoc`, and speaks over the ordinary gRPC client. `make test-plugin-reference` takes it through `plugin.ProtocolTest`; it needs `python3` with pip and installs the pinned wheels into a temporary directory.

## The import guard

A Go plugin imports of go-qrdb only `sdk/go/plugin` and the generated protos (`sdk/go/proto`, `pkg/api/grpc/proto`). With any other package it could act without its own principal when it is compiled in, and could not run sandboxed from the same source. The command `pluginimports` refuses such an import; run it in the plugin's CI with the plugin's build tags:

```sh
go get -tool github.com/jeremyhahn/go-qrdb/sdk/go/plugin/importguard/cmd/pluginimports
GOFLAGS=-tags=plugin_invoices go tool pluginimports ./...
```

- It names each import it refuses and exits with a status other than 0. Test files are held to the same rule.
- Set the tags in `GOFLAGS`: the command's own `-tags` flag has no effect. A file the tags leave out is still checked, but a package with no file left is not seen.
- It does not follow the imports of the plugin's dependencies, and knows go-qrdb's packages only: a parent that re-exports the SDK guards its own.
- `importguard.Analyzer` is the same check for a CI that has its own analysis driver.

## Importing the protos

Build a proto that imports the contract with the `sdk/go` module's `proto` directory on the include path, as for the permission option in [api-server/api.md](../api-server/api.md).
