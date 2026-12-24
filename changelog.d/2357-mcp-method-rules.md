Added:

- feat(mcp): the MCP listener enforces rate-limit rules on module methods. A tool derived from a module method is throttled by the method's rule as well as its permission's, a public one by the caller's source address, and its audit record names the method. An MCP listener now starts with a rule naming a method one of its modules registers; it still refuses a rule on any other name. Listing the tools draws on no rule.
