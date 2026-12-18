Added:

- feat(ratelimit): the node refuses to start on a method rate-limit rule while authentication is disabled (`UnenforcedMethodRuleError`, naming no listener), and an MCP listener, the node's or one an embedder starts with `NewMCPServer`, refuses a method rule on the middleware it admits through (`UnenforcedMethodRuleError`).
