Added:

- **The plugin manifest has a published schema (#2779).** `plugin.yaml` is
  described by `sdk/go/plugin/manifest/plugin.schema.json`, a closed JSON
  Schema; `manifest.Parse` and `manifest.Validate` apply it with the rules on
  the plugin's id and its proto packages, and `manifest.ParseRange` reads its
  version ranges.
