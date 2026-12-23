Fixed:

- **Derived MCP tools follow the public and argument rules (#2356).** A
  method declared public that `PublicMCPTools()` does not list serves any
  authenticated caller under `identity:public`; only a listed one is
  anonymous. A 64-bit integer argument must be a strict base-10 string,
  checked through `Any`, extensions and nested messages alike, and an
  explicit `null` argument is refused as invalid_argument. A
  `google.protobuf.Value` request takes the arguments object itself as its
  Value rather than the `{"value": <request>}` wrapping.
