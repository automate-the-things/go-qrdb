Changed:

- **Breaking: a server starts only with a TLS configuration the constructor
  built (#2856).** REST, gRPC, MCP and the Unix socket refuse any other at
  start with `*tlsconfig.NotBuiltError`. Before, they raised an unset minimum
  version themselves. An embedder that passes its own `*tls.Config` builds it
  with `tlsconfig.Server` of `sdk/go/tlsconfig`. A mode that verifies client
  certificates needs a `ClientCAs` pool; pass an empty one if the trusted
  authorities come only from a hook.
- **A TLS hook cannot weaken a listener (#2856).** What a `GetConfigForClient`
  hook returns goes through the same constructor. Which client certificates a
  listener accepts does not change.

Removed:

- **`WeakTLSVersionError` of the REST, gRPC, MCP and Unix servers (#2856).**
  `*tlsconfig.NotBuiltError` replaces it.
