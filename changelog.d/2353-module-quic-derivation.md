Changed:

- **A module's QUIC methods come from its `RegisterGRPC` (#2353).** The QUIC
  server calls a module's `RegisterGRPC` and projects every unary method onto
  the native frame protocol, keyed by its full gRPC method name and authorized
  by its `(qrdb.v1.permission)` option, so a module that implements only
  `RegisterGRPC` answers on QUIC. `RegisterQUIC` is now optional: it runs next
  on the same registrar, which skips a method the module's `RegisterGRPC`
  already registered, so a `RegisterQUIC` that delegates to `RegisterGRPC`
  registers each method once. A unary `RegisterGRPC` method with no option that
  is not declared public now fails QUIC server construction, as it fails MCP.
