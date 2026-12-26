Added:

- feat(rest): the REST listener enforces a rate-limit rule that names a module
  method (#2357). A call over the rule answers 429 with `Retry-After`, a
  no-login method is held to it by source address, and a node whose only
  listener is REST now starts with such a rule. The audit record of a REST call
  names its method and transport. The exported
  `middleware.AuthMiddleware.LimitPublicHTTP` is removed: call `Admit` with a
  public `Call` instead.
