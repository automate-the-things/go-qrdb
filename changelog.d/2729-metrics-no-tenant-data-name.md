Added:

- **An integration test checks `/metrics` for names a tenant chose (#2729).**
  It writes databases, keys, vector namespaces, time series, collections,
  indexes, locks and users under marked names over REST, gRPC, QUIC, MCP and
  the Unix socket, and fails if any metric name, label or help text carries
  one of them. No metric's labels change.
