Changed:

- **Start-up refuses a derived MCP tool name over 64 characters (#2356).** A module method whose derived tool name is longer fails the MCP server's construction with an error naming the module, the method and the tool name; shorten the package, service or method name.
