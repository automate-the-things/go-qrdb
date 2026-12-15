Changed:

- **A module's MCP tools come from its method descriptors (#2356).** Every
  unary method a module registers through `RegisterGRPC` is now an MCP tool
  (`pkg.v1.Service/Get` → `pkg_v1_Service_Get`). Its input schema is the JSON
  Schema of the request message and its permission is the method's
  `(qrdb.v1.permission)` option. A call decodes its arguments into the request
  message with protojson, and a bad argument is answered as invalid_argument. A
  unary method with no option that is not declared public fails MCP server
  construction, and so does a derived name another tool already holds.

Removed:

- **`apimodule.MCPToolPermissioner` and `qrdbsdk.ModuleMCPToolPermissioner`
  (#2356).** The second permission table is gone. A tool registered by hand
  through `RegisterMCP` declares no permission and is default-denied on an
  authenticated server unless `PublicMCPTools()` lists it. Move such a tool to
  a proto method that carries the option.
