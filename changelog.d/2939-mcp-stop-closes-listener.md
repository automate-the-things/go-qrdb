Fixed:

- **Stopping the MCP server right after it started no longer leaves its port open for a moment (#2939).** A stop that came before the server's accept loop had begun returned while the listener still accepted connections; it now returns once the listener is closed.
