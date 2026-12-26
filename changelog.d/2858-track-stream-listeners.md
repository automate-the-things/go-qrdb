Added:

- **A listener can end the open connections of one peer (#2858).** The REST (HTTP/1.1 and HTTP/2), MCP, gRPC and Unix socket listeners can now keep each connection by the client certificate it was opened with, so one peer's open connections and streams can be closed at once while every other peer's stay open. Nothing turns this on yet, and a server without it behaves as before.
