Fixed:

- **A quota update over MCP stores every limit (#2919).** The Go SDK's MCP
  transport did not send `system_barrier_quota` and `max_dedicated_wal_groups`,
  and the server reads a missing limit as 0, so each quota update through it
  set both stored limits to 0. The transport now sends every limit.
