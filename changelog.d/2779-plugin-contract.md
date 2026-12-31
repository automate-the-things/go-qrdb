Added:

- **The plugin manifest has a published schema (#2779).** `plugin.yaml` is
  described by `sdk/go/plugin/manifest/plugin.schema.json`, a closed JSON
  Schema; `manifest.Parse` and `manifest.Validate` apply it with the rules on
  the plugin's id and its proto packages, and `manifest.ParseRange` reads its
  version ranges.
- **The plugin protocol `plugin.v1` is published (#2779).** `plugin/v1/plugin.proto`
  in the `sdk/go` module's `proto` directory defines how a plugin that runs as
  its own executable registers, reports ready and healthy, answers the calls
  its host forwards with their caller, tenant, request id and deadline, and
  stops. The plugin only dials its host's socket, so any language with a gRPC
  client can speak it. No host serves it yet.
- **The Go SDK for plugins is `sdk/go/plugin` (#2779).** A plugin implements
  `plugin.Plugin` and calls `plugin.Main`, which registers it with the host
  that started it, serves its gRPC services, answers health checks and stops
  it. A plugin the host does not run ends with a `*plugin.RefusedError` that
  matches `ErrManifest`, `ErrContractVersion`, `ErrDisabled`, `ErrUnmet` or
  `ErrRegistrationClosed`.
- **A plugin in any language can be tested against the contract (#2779).**
  `plugin.TestHost` serves `plugin.v1` on a local socket, forwards calls to the
  plugin with the caller a test names and serves the plugin a stand-in for the
  platform's API. `plugin.ProtocolTest` takes the plugin from registration to
  its stop, and a plugin that fails gives a `*plugin.StepError` naming the step.
- **A guard keeps a Go plugin on the contract (#2779).** The command
  `pluginimports` (`sdk/go/plugin/importguard`) refuses a plugin that imports
  more of go-qrdb than `sdk/go/plugin` and the generated protos. A plugin runs
  it in its CI.
- **A reference plugin in Python shows the contract needs no SDK (#2779).**
  `test/plugin/reference/python` is written from the published descriptor set
  and schema; `make test-plugin-reference` takes it through the protocol test.
