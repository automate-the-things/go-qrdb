# Plugin lock

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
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
duplicate or of an invalid value in an entry names the plugin; in an
entry, that of an unknown field or of a value that is not a string gives the
entry's number.

## The build check

Run in the distribution's directory, before its build:

```
go run github.com/jeremyhahn/go-qrdb/sdk/go/plugin/lock/cmd/pluginlock check
```

The distribution's `go.mod` must require the module
`github.com/jeremyhahn/go-qrdb/sdk/go`, which holds the command. `-dir
<directory>` after `check` names another directory than the current one. In
this repository, `make check-plugin-lock PLUGIN_DIST=<directory>` runs the same
command. The command exits with status 1, naming the plugin, when:

- `go.mod` does not require a locked plugin, or requires another version;
- `go.sum` has no digest for a locked plugin, or another one;
- a `replace` directive applies to a locked plugin. A replacement is not the
  locked module, and a directory has no digest. To ship a fork, lock the fork's
  own module;
- `go.mod` requires a plugin the lock does not hold. A plugin is a module with
  a `plugin.yaml` at its root; the command downloads the required modules to
  look for one, and a module it cannot download is a failure. For a module
  replaced by a directory it looks in that directory. It looks only when every
  locked plugin matches.

It also refuses a `go.mod` with no `go` directive or one before 1.17, which
does not list every module of the build, and a distribution with a `vendor`
directory, whose files the Go toolchain does not verify against `go.sum`. It
ignores a `go.work` file and changes no file of the distribution.

For a program that has the files, `lock.Parse` reads the lock and `Lock.Check`
makes the same comparison. `Check` takes the contents of `go.mod` and `go.sum`
and a function, `ModuleFiles.IsPlugin`, that reports whether a module holds a
`plugin.yaml`; it does not look for a `vendor` directory. A refusal that
concerns one plugin is a `*PluginError`.
