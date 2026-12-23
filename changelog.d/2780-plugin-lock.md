Added:

- feat(plugin): `sdk/go/plugin/lock` reads a distribution's plugin lock file, `plugins.lock`: one entry per in-process plugin with its id, repository, version, digest and build tag, in a closed schema (#2780). See `docs/plugin-lock/README.md`.
