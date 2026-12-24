Fixed:

- **Stop closes the listener of a server that was just started (#2830).** Stopping the MCP, REST or gRPC server before its background serve loop had begun returned with the port still accepting connections. Stop now closes the listener and waits for the serve loop to end; a listener the embedder handed to the server with `WithMCPListener`, `WithRESTListener` or `WithGRPCListener` stays open for the embedder, as before.
