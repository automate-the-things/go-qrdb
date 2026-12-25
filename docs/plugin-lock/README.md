# Plugin lock

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-24
> Conflicts with this document are defects. Fix them here first.

A distribution's in-process plugins are one lock file (SPEC row `plugin-lock`).
It is named `plugins.lock` and sits beside the `go.mod` of the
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
entries with one `id` or one `repository` are refused. The refusal of a
duplicate or of an invalid value names the plugin.

## The build check

Run in the distribution's directory, before its build:

```
go run github.com/jeremyhahn/go-qrdb/sdk/go/plugin/lock/cmd/pluginlock check
```

In this repository, `make check-plugin-lock PLUGIN_DIST=<directory>` runs the
same command. It fails, naming the plugin, when:

- `go.mod` does not require a locked plugin, or requires another version;
- `go.sum` has no digest for a locked plugin, or another one;
- a `replace` directive applies to a locked plugin. A replacement is not the
  locked module, and a directory has no digest. To ship a fork, lock the fork's
  own module;
- `go.mod` requires a plugin the lock does not hold. A plugin is a module with
  a `plugin.yaml` at its root; the command downloads the required modules to
  look for one, and a module it cannot download is a failure.

It also refuses a `go.mod` with a `go` directive before 1.17, which does not
list every module of the build, and a distribution with a `vendor` directory,
whose files the Go toolchain does not verify against `go.sum`. It ignores a
`go.work` file and changes no file of the distribution.

`Lock.Check` is the same comparison for a program that has the files.
