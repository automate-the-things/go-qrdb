Added:

- **Roles carry attributes, a display name, a description and metadata on every API (#2808).** Create, update, get, get by name and list take or return the four fields over gRPC, REST, QUIC and MCP. On update a field that is not named stays as it is, an empty value clears it, and any other value replaces it whole. A value over its limit is refused as an invalid argument and nothing is written. The fields grant nothing, and a built-in role refuses them.
- **A rename that lands while the same role is being deleted is no longer overwritten by the delete (#2808).** The delete marks the role it read, and answers a conflict when it keeps losing to other writers.
