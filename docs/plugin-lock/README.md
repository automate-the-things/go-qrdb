# Plugin lock

A distribution's in-process plugins are one lock file (SPEC row `plugin-lock`,
#2780). It is named `plugins.lock` and sits beside the `go.mod` of the
distribution's main module. Package `sdk/go/plugin/lock` reads it.

## The file

```yaml
apiVersion: v1
plugins:
  - id: example.reference
    repository: example.com/reference-plugin
    version: v1.0.0
    digest: h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=
    tag: plugin_reference
```

| Field | Meaning |
|---|---|
| `apiVersion` | The schema version: `v1`. Any other value is refused. |
| `plugins` | One entry per plugin. A distribution with none writes `plugins: []`. |
| `id` | The plugin's id: two or more lower-case labels joined by dots. |
| `repository` | The plugin's Go module path. |
| `version` | The module version, in canonical form (`v1.2.3`). |
| `digest` | The Go module hash of the module zip: the `h1:` value `go.sum` records for the module, not the one of its `/go.mod` line. |
| `tag` | The build tag the plugin is compiled in under. |

Every field is required. An unknown field, a second YAML document, and two
entries with one `id` or one `repository` are refused; a refusal names the
plugin.
