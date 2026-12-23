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
