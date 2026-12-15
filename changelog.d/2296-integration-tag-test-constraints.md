Fixed:

- **The nightly lint sweep typechecks the test files under the integration tag again (#2296).** `cmd/qrdb/bindings_authorize_test.go` and `sdk/go/node/embedder_probe_release_test.go` now carry the `!integration` build constraint of the helpers they use, so `make lint-sweeps` no longer fails on `undefined: rbacMockTransport` and `undefined: preboundServerTLS`.
