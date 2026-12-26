# Plugin lock references

`testdata/reference/plugin` is a plugin module and
`testdata/reference/distribution` a distribution whose `plugins.lock` holds it.
Only tests use them: `sdk/go/plugin/lock/cmd/pluginlock` packs the plugin into
a module zip, serves it from a file `GOPROXY` and checks the distribution
against its lock. go-qrdb itself ships no plugin.

They are under `testdata` because the plugin is published nowhere, so the
module gates (`deps-check`, `check-mod-tidy`) cannot resolve it.

A change to a file of the plugin changes its module digest: the test fails and
prints the digest to write in `distribution/plugins.lock` and
`distribution/go.sum`.
