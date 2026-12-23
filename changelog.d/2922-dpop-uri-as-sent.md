Fixed:

- **The DPoP URI is the one the client sent (#2922).** On REST the
  `DPoPRequest` URI keeps the path's escapes, so `/kv/a%2Fb` is no longer
  carried as `/kv/a/b`. On gRPC-Web it includes the `/grpc-web/` prefix.
  A correct proof for either request no longer fails an authenticator's `htu`
  check. Routing and authorization still use the decoded path, and native gRPC
  is unchanged.
