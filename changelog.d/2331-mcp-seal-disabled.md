Fixed:

- The MCP `qrdb_barrier_status` tool now reports `seal_disabled` on a node started with `seal.enabled=false`, as REST, gRPC, QUIC and Unix do (#2331). Before, an MCP client read the flag as false and could offer encryption setup the node refuses.
