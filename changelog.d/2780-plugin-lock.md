Added:

- feat(plugin): `sdk/go/plugin/lock` reads a distribution's plugin lock file, `plugins.lock`: one entry per in-process plugin with its id, repository, version, digest and build tag, in a closed schema (#2780). See `docs/plugin-lock/README.md`.
- feat(plugin): `pluginlock check` (`sdk/go/plugin/lock/cmd/pluginlock`, `make check-plugin-lock PLUGIN_DIST=<directory>`) fails a distribution whose `go.mod` and `go.sum` differ from its lock, naming the plugin: a missing module, another version or digest, a `replace` of a plugin, or a plugin the lock does not hold (#2780).
